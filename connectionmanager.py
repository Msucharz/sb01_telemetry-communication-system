import socket
import pickle
import multiprocessing as mp
from config import CONFIG
MQTT_accepted_message_types = ["CONNECT", "CONNACK", "SUBSCRIBE", "SUBACK", "UNSUBSCRIBE", "UNSUBACK", "PUBLISH", "PUBACK", "DISCONNECT", "PINGREQ", "PINGRESP", "INCORR"]

class MQTTMsg():
    """simple class which represents an MQTT message
    """
    # if this wasn't python I could implement the messages according to the MQTT specification, but that requires bitwise operations, so strings it is
    def __init__(self, type: str, topic=..., data=...):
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
    
    def encode_to_str(self):
        return self.type+";"+(self.topic if self.topic is not ... else "NULL")+";"+(str(self.data) if self.data is not ... else "NULL")

    @classmethod
    def unpickle(cls, data):
        return pickle.loads(data)
    
    @classmethod
    def decode_from_str(cls, data: str):
        values = data.split(";", 2)
        return cls(values[0], topic=values[1], data=values[2])
        

class Connection(mp.Process):
    def __init__(self, client_socket: socket.socket):
        self.sock = client_socket

    def is_connected(self):
        try:
            data = self.sock.recv(16, socket.MSG_DONTWAIT | socket.MSG_PEEK)
            if len(data) == 0:
                return True
        except BlockingIOError:
            return False
        except ConnectionResetError:
            return True
        return False

    def client_send(self, message: bytes):
        self.sock.send(message)

    def client_recv(self):
        return self.sock.recv(1024)
    
    def close_socket(self):
        self.sock.close()


class Publisher(Connection):
    def __init__(self, topic, client_socket, broker_input_queue: mp.Queue):
        super().__init__(client_socket)
        self.broker_input_queue = broker_input_queue
        self.topic = topic

    def run(self):
        while True:
            message = MQTTMsg.decode_from_str(self.client_recv().decode())
            match message.type:
                case "CONNECT":
                    self.client_send(MQTTMsg("CONNACK").encode_to_str().encode())
                case "DISCONNECT":
                    self.close_socket()
                case "PUBLISH":
                    self.client_send(MQTTMsg("PUBACK").encode_to_str().encode())
                    self.broker_input_queue.put(message.pickle())
                case "PINGREQ":
                    self.client_send(MQTTMsg("PINGRESP").encode_to_str().encode())
                case _:
                    self.client_send(MQTTMsg("INCORR").encode_to_str().encode())


class Subscriber(Connection):
    def __init__(self, client_socket: socket.socket, broker_input_queue: mp.Queue, broker_output_queue: mp.Queue):
        super().__init__(client_socket)
        self.topic = None
        self.data = None
        self.broker_input_queue = broker_input_queue
        self.broker_output_queue = broker_output_queue
    
    def run(self):
        while True:
            if self.broker_output_queue.empty():
               client_data = self.sock.recv(1024, socket.MSG_DONTWAIT)
               if len(client_data) != 0:
                    client_data = MQTTMsg.decode_from_str(client_data.decode())
                    match client_data.type:
                        case "CONNECT":
                            self.client_send(MQTTMsg("CONNACK").encode_to_str().encode())
                        case "DISCONNECT":
                            self.close_socket()
                        case "PINGREQ":
                            self.client_send(MQTTMsg("PINGRESP").encode_to_str().encode())
                        case "SUBSCRIBE":
                            self.broker_input_queue.put(client_data.pickle())
                            self.client_send(MQTTMsg("SUBACK").encode_to_str().encode())
                        case "UNSUBSCRIBE":
                            self.broker_input_queue.put(client_data.pickle())
                            self.client_send(MQTTMsg("UNSUBACK").encode_to_str().encode())
                        case _:
                            self.client_send(MQTTMsg("INCORR").encode_to_str().encode())
            else:
                while not self.broker_output_queue.empty():
                    msg = MQTTMsg.unpickle(self.broker_output_queue.get())
                    match msg.type:
                        case "PUBLISH":
                            self.data = msg.data
                        case _:
                            # something went wrong, ignore message
                            pass
                   

class PublisherServer(mp.Process):
    def __init__(self, communication_queue):
        self.commqueue = communication_queue
        self.address = CONFIG['system']['server_addr']
        self.socknum = CONFIG['system']['publisher_server_socker_number']
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.bind((self.address, self.socknum))

    def open(self):
        self.socket.listen()
        while True:
            connection = self.socket.accept()
            client = Publisher(connection, self.commqueue)
            client.start()


class SubscriberServer(mp.Process):
    def __init__(self, communication_queue):
        self.commqueue = communication_queue
        self.address = CONFIG['system']['server_addr']
        self.socknum = CONFIG['system']['subscriber_server_socker_number']
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.bind((self.address, self.socknum))

    def open(self):
        self.socket.listen()
        while True:
            self.cleanup()
            connection = self.socket.accept()
            client = Subscriber(connection, self.commqueue)
            client.start()
