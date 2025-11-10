# =========================================================
#
#   main program file, contains definition of Broker class
#            and starts the whole MQTT server
#
# =========================================================

import time
import logging
import multiprocessing as mp
from connectionmanager import Server
from structures import ExperimentLog, CommLog, MQTTMsg, Topic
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


    def run(self):
        """starts the entire server
        """
        self.server.start()

        if self.verbose:
            self.logger.debug("Starting MQTT Broker...")

        while True:
            message = MQTTMsg.unpickle(self.broker_input_queue.get())
            self.logger.debug(f"Received message from Connection@{message.connection_uuid}: {message.encode_to_str()}")
            commlog = CommLog("BROKER<-CONNECTION", time.time(), message.encode_to_str())
            self.database.log(commlog, "communication_log.csv")

            match message.type:
                case "DISCONNECT":
                    self.logger.debug(f"Connection@{message.connection_uuid} disconnected.")
                    self.broker_to_server_queue.put(MQTTMsg("DISCONNECT", message.connection_uuid).pickle())

                case "PUBLISH":
                    self.logger.debug(f"Storing published data from Connection@[{message.connection_uuid}] on topic '{message.topic}': {message.data}")
                    self.database.push(ExperimentLog(message.topic, time.time(), message.data), message.topic)
                    self.update_topic(message.topic, message.data)
                    self.broker_to_server_queue.put(MQTTMsg("PUBACK", message.connection_uuid, topic=message.topic).pickle())
                    for subscriber in self.topics[message.topic].subscribers:
                        self.logger.debug(f"subscribers: {self.topics[message.topic].subscribers}")
                        message.connection_uuid = subscriber
                        self.broker_to_server_queue.put(message.pickle())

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
