import socket
import pickle
import multiprocessing as mp
from config import CONFIG
MQTT_accepted_message_types = ["CONNECT", "CONNACK", "SUBSCRIBE", "SUBACK", "UNSUBSCRIBE", "UNSUBACK", "PUBLISH", "PUBACK", "DISCONNECT", "PINGREQ", "PINGRESP"]

class MQTTMsg():
    """simple class which represents an MQTT message
    """
    # if this wasn't python I could implement the messages according to the MQTT specification, but that requires bitwise operations, so strings it is
    def __init__(self, type: str, data=..., topic=...):
        if type not in MQTT_accepted_message_types:
            raise(ValueError(f"Unknown MQTT message type: {type}"))
        self.type = type
        if self.type == "PUBLISH":
            if data is ...:
                raise(ValueError("message is of type PUBLISH but no data was given"))
            elif topic is ...:
                raise(ValueError("message is of type PUBLISH but no topic was given"))
            else:
                self.data = data
                self.topic = topic
        elif self.type == "SUBSCRIBE":
            if topic is ...:
                raise(ValueError("message is of type SUBSCRIBE but no topic was given"))
            else:
                self.topic = topic
    
    def pickle(self):
        return pickle.dumps(self)
    
    @classmethod
    def unpickle(cls, data):
        return pickle.loads(data)
        
        

class ConnectionServer(mp.Process):
    def __init__(self, communication_queue):
        self.commqueue = communication_queue
        self.address = CONFIG['system']['server_addr']
        self.socknum = CONFIG['system']['server_socker_number']
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.bind((self.address, self.socknum))

    def check_connection(sock: socket.socket):
        try:
            data = sock.recv(16, socket.MSG_DONTWAIT | socket.MSG_PEEK)
            if len(data) == 0:
                return True
        except BlockingIOError:
            return False
        except ConnectionResetError:
            return True
        return False

    def open(self):
        self.socket.listen()
        while True:
            connection = self.socket.accept()
            client = Connection(connection, self.commqueue)
            client.start()


class Connection(mp.Process):
    def __init__(self, client_socket: socket.socket, communication_queue: mp.Queue):
        self.sock = client_socket
        self.commqueue = communication_queue

    def client_send(self, message: bytes):
        self.sock.send(message)

    def client_recv(self):
        return self.sock.recv(1024)
    



class Publisher(Connection):
    def __init__(self, topic, client_socket, communication_queue):
        super().__init__(client_socket, communication_queue)
        self.topic = topic

    def run(self):
        while True:
            data = self.client_recv()
            message = MQTTMsg("PUBLISH", data=data, topic=self.topic)
            self.commqueue.put(message)
            


class Subscriber(Connection):
    def __init__(self, topic, client_socket, communication_queue):
        super().__init__(client_socket, communication_queue)
        self.topic = topic
