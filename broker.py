import socket
import multiprocessing as mp
from connectionmanager import PublisherServer, SubscriberServer, Subscriber, MQTTMsg
from dbmanager import ExperimentLog, CommLog, DB
from config import CONFIG


class MQTTBroker(mp.Process):
    def __init__(self):
        self.database = DB()
        self.downlink_queue = mp.Queue(CONFIG['system']['max_connections'])
        self.publisher_server = PublisherServer(self.connection_queue)
        self.subscriber_server = SubscriberServer(self.downlink_queue)

    def run(self):
        while True:
            message = self.connection_queue.get()
            self.database.log(message, "communication_log.csv")
            # interpret message and execute
            pass
