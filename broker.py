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
from structures import ExperimentLog, CommLog, MQTTMsg, Topic, MQTTError, MQTTTypes
from dbmanager import DB
from pickle import dumps as pickle
from pickle import loads as unpickle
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
        self.pids_in_use = set()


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
    
    def get_packet_id(self):
        first_id = b'\xff\xff'
        while first_id in self.pids_in_use:
            first_id = (int.from_bytes(first_id, 'big') - 1).to_bytes(2, 'big')
        return first_id
    
    def release_packet_id(self, packet_id: bytes):
        if packet_id in self.pids_in_use:
            self.pids_in_use.remove(packet_id)


    def run(self):
        """starts the entire server
        """
        self.server.start()

        if self.verbose:
            self.logger.debug("Starting MQTT Broker...")

        while True:
            message = unpickle(self.broker_input_queue.get())
            self.logger.debug(f"Received message from Connection@{message.connection_uuid}: {message.stringify()}")
            commlog = CommLog("BROKER<-CONNECTION", time.time(), message.stringify())
            self.database.log(commlog, "communication_log.csv")

            match message.type:
                case MQTTTypes.CONNECT:
                    self.logger.debug(f"Connection@[{message.connection_uuid}] connected.")
                    self.broker_to_server_queue.put(pickle(MQTTMsg(MQTTTypes.CONNACK, message.connection_uuid, message.packet_id)))

                case MQTTTypes.PUBLISH:
                    self.logger.debug(f"Storing published data from Connection@[{message.connection_uuid}] on topic '{message.topic}': {message.data}")
                    self.database.push(ExperimentLog(message.topic, time.time(), message.data), message.topic)
                    self.update_topic(message.topic, message.data)
                    self.broker_to_server_queue.put(pickle(MQTTMsg(MQTTTypes.PUBACK, message.connection_uuid, message.packet_id, topic=message.topic)))
                    for subscriber in self.topics[message.topic].subscribers:
                        self.logger.debug(f"subscribers: {self.topics[message.topic].subscribers}")
                        message.connection_uuid = subscriber
                        self.broker_to_server_queue.put(pickle(message))

                case MQTTTypes.PUBACK:
                    self.logger.debug(f"Received PUBACK from Connection@{message.connection_uuid} for packet ID {message.packet_id}")
                    self.release_packet_id(message.packet_id)

                case MQTTTypes.SUBSCRIBE:
                    self.logger.debug(f"Adding subscriber Connection@{message.connection_uuid} to topic '{message.topic}'")
                    self.broker_to_server_queue.put(pickle(MQTTMsg(MQTTTypes.SUBACK, message.connection_uuid, message.packet_id, topic=message.topic)))
                    try:
                        self.create_topic(message.topic)
                    except MQTTError:
                        self.logger.debug(f"Topic '{message.topic}' already exists, sending current data.")
                        self.broker_to_server_queue.put(pickle(MQTTMsg(MQTTTypes.PUBLISH, message.connection_uuid, self.get_packet_id(), topic=message.topic, data=self.topics[message.topic].get_data())))
                    self.topics[message.topic].add_subscriber(message.connection_uuid)

                case MQTTTypes.UNSUBSCRIBE:
                    self.logger.debug(f"Removing subscriber Connection@{message.connection_uuid} from topic '{message.topic}'")
                    if message.topic in self.topics:
                        self.topics[message.topic].remove_subscriber(message.connection_uuid)
                    self.broker_to_server_queue.put(pickle(MQTTMsg(MQTTTypes.UNSUBACK, message.connection_uuid, message.packet_id, topic=message.topic)))

                case MQTTTypes.PINGREQ:
                    self.logger.debug(f"Received PINGREQ from Connection@{message.connection_uuid}, sending PINGRESP...")
                    self.broker_to_server_queue.put(pickle(MQTTMsg(MQTTTypes.PINGRESP, message.connection_uuid, None)))

                case MQTTTypes.DISCONNECT:
                    self.logger.debug(f"Connection@{message.connection_uuid} disconnected.")
                    self.broker_to_server_queue.put(pickle(MQTTMsg(MQTTTypes.DISCONNECT, message.connection_uuid, None)))

                case _:
                    self.logger.debug(f"Received unknown message type from Connection@{message.connection_uuid}, ignoring")


if __name__ == "__main__":
    broker = MQTTBroker(verbose=True)
    broker.run()
