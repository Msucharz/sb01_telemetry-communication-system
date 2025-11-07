import pickle
import logging
import multiprocessing as mp
from connectionmanager import Server, Connection, MQTTMsg
from dbmanager import ExperimentLog, CommLog, DB
from config import CONFIG


class Topic:
    def __init__(self, name: str):
        self.name = name
        self.last_data = None
        self.subscribers = []

    def add_subscriber(self, uuid):
        if uuid not in self.subscribers:
            self.subscribers.append(uuid)

    def remove_subscriber(self, uuid):
        if uuid in self.subscribers:
            self.subscribers.remove(uuid)
    
    def update_data(self, data):
        self.last_data = data


class MQTTBroker():
    def __init__(self, verbose: bool = False):
        self.verbose = verbose
        if self.verbose:
            self.logger = mp.log_to_stderr(level=logging.DEBUG)
        self.database = DB()
        self.broker_input_queue = mp.Queue(CONFIG['system']['max_connections'])
        self.broker_to_server_queue = mp.Queue(CONFIG['system']['max_connections'])
        self.server = Server(self.broker_input_queue, self.broker_to_server_queue , verbose=self.verbose)
        self.topics = {}

    def update_topic(self, topic: str, data):
        if topic not in self.topics:
            self.topics[topic] = Topic(topic)
        self.topics[topic].update_data(data)

    def run(self):
        self.server.start()

        if self.verbose:
            self.logger.debug("Starting MQTT Broker...")

        while True:
            message = MQTTMsg.unpickle(self.broker_input_queue.get())
            self.logger.debug(f"Received message from Connection@{message.connection_uuid}: {message.encode_to_str()}")
            msg_split = message.encode_to_str().split(";", 3)
            commlog = CommLog(msg_split[0], msg_split[2], msg_split[3])
            self.database.log(commlog, "communication_log.csv")

            match message.type:
                case "DISCONNECT":
                    self.logger.debug(f"Connection@{message.connection_uuid} disconnected.")
                    self.broker_to_server_queue.put(MQTTMsg("DISCONNECT", message.connection_uuid).pickle())

                case "PUBLISH":
                    self.logger.debug(f"Storing published data from Connection@[{message.connection_uuid}] on topic '{message.topic}': {message.data}")
                    self.database.push(ExperimentLog(message.topic, message.timestamp, message.data), message.topic)
                    self.update_topic(message.topic, message.data)
                    self.broker_to_server_queue.put(MQTTMsg("PUBACK", message.connection_uuid, topic=message.topic).pickle())
                    # ===================================================
                    #       need to fix topic propagation
                    # ===================================================
                    for subscriber in self.topics[message.topic].subscribers:
                        message.connection_uuid = subscriber
                        self.broker_to_server_queue.put(message)

                case "SUBSCRIBE":
                    self.logger.debug(f"Adding subscriber Connection@{message.connection_uuid} to topic '{message.topic}'")
                    if message.topic not in self.topics:
                        self.topics[message.topic] = Topic(message.topic)
                    self.topics[message.topic].add_subscriber(message.connection_uuid)
                    self.broker_to_server_queue.put(MQTTMsg("SUBACK", message.connection_uuid, topic=message.topic).pickle())

                case "UNSUBSCRIBE":
                    self.logger.debug(f"Removing subscriber Connection@{message.connection_uuid} from topic '{message.topic}'")
                    if message.topic in self.topics:
                        self.topics[message.topic].remove_subscriber(message.connection_uuid)
                    self.broker_to_server_queue.put(MQTTMsg("UNSUBACK", message.connection_uuid, topic=message.topic).pickle())

                case "PINGREQ":
                    self.logger.debug(f"Received PINGREQ from Connection@{message.connection_uuid}, sending PINGRESP...")
                    self.broker_to_server_queue.put(MQTTMsg("PINGRESP", message.connection_uuid).pickle())

                case _:
                    self.logger.debug(f"Received unknown message type from Connection@{message.connection_uuid}, sending INCORR...")
                    self.broker_to_server_queue.put(MQTTMsg("INCORR", message.connection_uuid).pickle())


if __name__ == "__main__":
    broker = MQTTBroker(verbose=True)
    broker.run()
