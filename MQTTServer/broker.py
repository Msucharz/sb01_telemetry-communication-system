# =========================================================
#
#   main program file, contains definition of Broker class
#            and starts the whole MQTT server
#
# =========================================================

import time
import logging
import multiprocessing as mp
import argparse
from server import Server
from structures import ExperimentLog, CommLog, MQTTMsg, Topic, MQTTError, MQTTTypes
from dbmanager import DB
from pickle import dumps as pickle
from pickle import loads as unpickle
from config import CONFIG


class MQTTBroker():
    def __init__(self, verbose: bool = False, dry_run: bool = False):
        """main MQTT server class, parses incoming messages and responds accordingly

        :param verbose: write debug logs to stderr, defaults to False
        :type verbose: bool, optional
        :param dry_run: don't start server or database, for testing
        :type dry_run: bool, optional
        """
        self.verbose = verbose
        self.logger = None
        self.dry_run = dry_run
        if self.verbose:
            self.logger = mp.log_to_stderr(level=logging.DEBUG)
        if not dry_run:
            self.database = DB(self.logger)
        self.broker_input_queue = mp.Queue(CONFIG['system']['max_connections'])
        self.broker_to_server_queue = mp.Queue(CONFIG['system']['max_connections'])
        if not dry_run:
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
            first_id = (int.from_bytes(first_id, 'big', signed=False) - 1).to_bytes(2, 'big')
        self.pids_in_use.add(first_id)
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
            self.database.log(CommLog("BROKER<-CONNECTION", time.time(), message.stringify()))

            match message.type:
                case MQTTTypes.CONNECT:
                    self.logger.debug(f"Connection@[{message.connection_uuid}] connected.")
                    response = MQTTMsg(MQTTTypes.CONNACK, message.connection_uuid, message.packet_id)
                    self.database.log(CommLog("BROKER->CONNECTION", time.time(), response.stringify()))
                    self.broker_to_server_queue.put(pickle(response))

                case MQTTTypes.PUBLISH:
                    self.logger.debug(f"Storing published data from Connection@[{message.connection_uuid}] on topic '{message.topic}': {message.data}")
                    self.database.push(ExperimentLog(message.topic, time.time(), message.data), message.topic)
                    self.update_topic(message.topic, message.data)
                    response = MQTTMsg(MQTTTypes.PUBACK, message.connection_uuid, message.packet_id, topic=message.topic)
                    self.database.log(CommLog("BROKER->CONNECTION", time.time(), response.stringify()))
                    self.broker_to_server_queue.put(pickle(response))
                    for subscriber in self.topics[message.topic].subscribers:
                        self.logger.debug(f"subscribers: {self.topics[message.topic].subscribers}")
                        message.connection_uuid = subscriber
                        self.database.log(CommLog("BROKER->CONNECTION", time.time(), message.stringify()))
                        self.broker_to_server_queue.put(pickle(message))

                case MQTTTypes.PUBACK:
                    self.logger.debug(f"Received PUBACK from Connection@{message.connection_uuid} for packet ID {message.packet_id}")
                    self.release_packet_id(message.packet_id)

                case MQTTTypes.SUBSCRIBE:
                    self.logger.debug(f"Adding subscriber Connection@{message.connection_uuid} to topic '{message.topic}'")
                    response = MQTTMsg(MQTTTypes.SUBACK, message.connection_uuid, message.packet_id, topic=message.topic)
                    self.database.log(CommLog("BROKER->CONNECTION", time.time(), response.stringify()))
                    self.broker_to_server_queue.put(pickle(response))
                    try:
                        self.create_topic(message.topic)
                    except MQTTError:
                        self.logger.debug(f"Topic '{message.topic}' already exists, sending current data.")
                        response = MQTTMsg(MQTTTypes.PUBLISH, message.connection_uuid, self.get_packet_id(), topic=message.topic, data=self.topics[message.topic].get_data())
                        self.database.log(CommLog("BROKER->CONNECTION", time.time(), response.stringify()))
                        self.broker_to_server_queue.put(pickle(response))
                    self.topics[message.topic].add_subscriber(message.connection_uuid)

                case MQTTTypes.UNSUBSCRIBE:
                    self.logger.debug(f"Removing subscriber Connection@{message.connection_uuid} from topic '{message.topic}'")
                    if message.topic in self.topics:
                        self.topics[message.topic].remove_subscriber(message.connection_uuid)
                    response = MQTTMsg(MQTTTypes.UNSUBACK, message.connection_uuid, message.packet_id, topic=message.topic)
                    self.database.log(CommLog("BROKER->CONNECTION", time.time(), response.stringify()))
                    self.broker_to_server_queue.put(pickle(response))

                case MQTTTypes.PINGREQ:
                    self.logger.debug(f"Received PINGREQ from Connection@{message.connection_uuid}, sending PINGRESP...")
                    response = MQTTMsg(MQTTTypes.PINGRESP, message.connection_uuid, None)
                    self.database.log(CommLog("BROKER->CONNECTION", time.time(), response.stringify()))
                    self.broker_to_server_queue.put(pickle(response))

                case MQTTTypes.DISCONNECT:
                    self.logger.debug(f"Connection@{message.connection_uuid} disconnected.")
                    response = MQTTMsg(MQTTTypes.DISCONNECT, message.connection_uuid, None)
                    self.database.log(CommLog("BROKER->CONNECTION", time.time(), response.stringify()))
                    self.broker_to_server_queue.put(pickle(response))

                case _:
                    self.logger.debug(f"Received unknown message type from Connection@{message.connection_uuid}, ignoring")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog='MQTTBroker', description='Simple MQTT broker written as part of sb01_telemetry-communication-system')
    parser.add_argument("-v", "--verbose", action="store_true", help="print logs to console")
    args = vars(parser.parse_args())
    broker = MQTTBroker(verbose=args['verbose'])
    broker.run()
