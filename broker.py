import socket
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


class MQTTBroker(mp.Process):
    def __init__(self):
        self.database = DB()
        self.input_queue = mp.Queue(CONFIG['system']['max_connections'])
        self.server = Server(self.input_queue)
        self.topics = {}

    def update_topic(self, topic: str, data):
        if topic not in self.topics:
            self.topics[topic] = Topic(topic)
        self.topics[topic].update_data(data)

    def run(self):
        while True:
            message = MQTTMsg.unpickle(self.input_queue.get())
            self.database.log(message, "communication_log.csv")
            match message.type:
                case "DISCONNECT":
                    self.server.rm_uuid(message.client_id)
                case "PUBLISH":
                    self.database.push(ExperimentLog(message.topic, message.timestamp, message.data), message.topic)
                    self.update_topic(message.topic, message.data)
                    self.server.sendto(message.client_id, MQTTMsg("PUBACK", topic=message.topic).pickle())
                    for subscriber in self.topics[message.topic].subscribers:
                        self.server.sendto(subscriber, message)
                case "SUBSCRIBE":
                    if message.topic not in self.topics:
                        self.topics[message.topic] = Topic(message.topic)
                    self.topics[message.topic].add_subscriber(message.client_id)
                    self.server.sendto(message.client_id, MQTTMsg("SUBACK", topic=message.topic).pickle())
                case "UNSUBSCRIBE":
                    if message.topic in self.topics:
                        self.topics[message.topic].remove_subscriber(message.client_id)
                    self.server.sendto(message.client_id, MQTTMsg("UNSUBACK", topic=message.topic).pickle())
                case "PINGREQ":
                    self.server.sendto(message.client_id, MQTTMsg("PINGRESP").pickle())
                case _:
                    self.server.sendto(message.client_id, MQTTMsg("INCORR").pickle())
