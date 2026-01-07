# =========================================================
#
#   main program file, contains definition of Broker class
#            and starts the whole MQTT server
#
# =========================================================

import time
import logging
import multiprocessing as mp
from connection_stuff import Server
from structures import ExperimentLog, CommLog, MQTTMsg, Topic, MQTTError
from dbmanager import DB
from config import CONFIG


class MQTTBroker():
    def __init__(self, verbose: bool = False):
        """main MQTT server class, parses incoming messages and responds accordingly

        :param verbose: write debug logs to stderr, defaults to False
        :type verbose: bool, optional
        """
        self.verbose = verbose
        if self.verbose:
            self.logger = mp.log_to_stderr(level=logging.DEBUG)
        self.database = DB()
        self.broker_input_queue = mp.Queue(CONFIG['system']['max_connections'])
        self.broker_to_server_queue = mp.Queue(CONFIG['system']['max_connections'])
        self.server = Server(self.broker_input_queue, self.broker_to_server_queue , verbose=self.verbose)
        self.topics = {}


    def update_topic(self, topic: str, data):
        """updates the value of specified topic

        :param topic: the topic to be updated
        :type topic: str
        :param data: new value of topic
        :type data: float
        """
        if topic not in self.topics:
            self.topics[topic] = Topic(topic)
        self.topics[topic].update_data(data)

    def create_topic(self, topic: str):
        if topic not in self.topics:
            self.topics[topic] = Topic(topic)
        else:
            raise MQTTError("Topic already exists")
        


    def run(self):
        """starts the entire server
        """
        self.server.start()

        if self.verbose:
            self.logger.debug("Starting MQTT Broker...")

        while True:
            message = MQTTMsg.decode(self.broker_input_queue.get())
            self.logger.debug(f"Received message from Connection@{message.connection_uuid}: {message.stringify()}")
            commlog = CommLog("BROKER<-CONNECTION", time.time(), message.stringify())
            self.database.log(commlog, "communication_log.csv")

            match message.type:
                case "DISCONNECT":
                    self.logger.debug(f"Connection@{message.connection_uuid} disconnected.")
                    self.broker_to_server_queue.put(MQTTMsg("DISCONNECT", message.connection_uuid, None).encode())

                case "PUBLISH":
                    self.logger.debug(f"Storing published data from Connection@[{message.connection_uuid}] on topic '{message.topic}': {message.data}")
                    self.database.push(ExperimentLog(message.topic, time.time(), message.data), message.topic)
                    self.update_topic(message.topic, message.data)
                    self.broker_to_server_queue.put(MQTTMsg("PUBACK", message.connection_uuid, message.packet_id, topic=message.topic).encode())
                    for subscriber in self.topics[message.topic].subscribers:
                        self.logger.debug(f"subscribers: {self.topics[message.topic].subscribers}")
                        message.connection_uuid = subscriber
                        self.broker_to_server_queue.put(message.encode())

                case "SUBSCRIBE":
                    self.logger.debug(f"Adding subscriber Connection@{message.connection_uuid} to topic '{message.topic}'")
                    try:
                        self.create_topic(message.topic)
                    except MQTTError:
                        pass  # TODO: if topic already exists, immediately pass current topic value to subscriber
                    self.topics[message.topic].add_subscriber(message.connection_uuid)
                    self.broker_to_server_queue.put(MQTTMsg("SUBACK", message.connection_uuid, topic=message.topic).encode())

                case "UNSUBSCRIBE":
                    self.logger.debug(f"Removing subscriber Connection@{message.connection_uuid} from topic '{message.topic}'")
                    if message.topic in self.topics:
                        self.topics[message.topic].remove_subscriber(message.connection_uuid)
                    self.broker_to_server_queue.put(MQTTMsg("UNSUBACK", message.connection_uuid, topic=message.topic).encode())

                case "PINGREQ":
                    self.logger.debug(f"Received PINGREQ from Connection@{message.connection_uuid}, sending PINGRESP...")
                    self.broker_to_server_queue.put(MQTTMsg("PINGRESP", message.connection_uuid).encode())

                case _:
                    self.logger.debug(f"Received unknown message type from Connection@{message.connection_uuid}, ignoring")


if __name__ == "__main__":
    broker = MQTTBroker(verbose=True)
    broker.run()
