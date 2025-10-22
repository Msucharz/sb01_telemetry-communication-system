import socket
import multiprocessing as mp
from connectionmanager import PublisherServer, SubscriberServer, Subscriber, MQTTMsg
from dbmanager import ExperimentLog, CommLog, DB
from config import CONFIG


class MQTTBroker(mp.Process):
    def __init__(self):
        self.database = DB()
        self.input_queue = mp.Queue(CONFIG['system']['max_connections'])
        self.publisher_server = PublisherServer(self.input_queue)
        self.subscriber_server = SubscriberServer(self.input_queue)
        self.subscribers = []

    def cleanup(self):
        for subscriber in self.subscribers:
            if not subscriber.is_connected():
                self.subscribers.remove(subscriber)

    def run(self):
        while True:
            message = self.connection_queue.get()
            self.database.log(message, "communication_log.csv")
            # interpret message and execute
            pass
