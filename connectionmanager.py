import socket
import pickle
import uuid
import multiprocessing as mp
from config import CONFIG
MQTT_accepted_message_types = ["CONNECT", "CONNACK", "SUBSCRIBE", "SUBACK", "UNSUBSCRIBE", "UNSUBACK", "PUBLISH", "PUBACK", "DISCONNECT", "PINGREQ", "PINGRESP", "INCORR"]

class MQTTMsg():
    """simple class which represents an MQTT message
    """
    # if this wasn't python I could implement the messages according to the MQTT specification, but that requires bitwise operations, so strings it is
    def __init__(self, type: str, connection_uuid: uuid, topic=..., data=...):
        self.connection_uuid = connection_uuid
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
        return self.type+";"+self.connection_uuid+";"+(self.topic if self.topic is not ... else "NULL")+";"+(str(self.data) if self.data is not ... else "NULL")

    @classmethod
    def unpickle(cls, data):
        return pickle.loads(data)
    
    @classmethod
    def decode_from_str(cls, data: str):
        values = data.split(";", 3)
        return cls(values[0], values[1], topic=values[2], data=values[3])
        

class Connection(mp.Process):
    def __init__(self, client_socket: socket.socket, uuid: uuid, broker_input_queue: mp.Queue, broker_output_queue: mp.Queue):
        self.uuid = uuid
        self.sock = client_socket
        self.broker_input_queue = broker_input_queue
        self.broker_output_queue = broker_output_queue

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

    def run(self):
        while True:
            msg = self.sock.recv(1024, socket.MSG_DONTWAIT)
            if len(msg) != 0:
                message = MQTTMsg.decode_from_str(msg.decode())
                match message.type:
                    case "CONNECT":
                        self.client_send(MQTTMsg("CONNACK").encode_to_str().encode())
                    case "DISCONNECT":
                        self.close_socket()
                        self.broker_input_queue.put(message.pickle())
                    case _:
                        self.broker_input_queue.put(message.pickle())
            else:
                while not self.broker_output_queue.empty():
                    broker_output = MQTTMsg.unpickle(self.broker_output_queue.get())
                    broker_output = broker_output.encode_to_str()
                    self.client_send(broker_output.encode())


class Server(mp.Process):
    def __init__(self, broker_input_queue):
        self.broker_inqueue = broker_input_queue
        self.address = CONFIG['system']['server_addr']
        self.socknum = CONFIG['system']['server_socker_number']
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.bind((self.address, self.socknum))
        self.connqueues = []
    
    def sendto(self, connection_uuid: uuid, msg: MQTTMsg):
        for id, queue in self.connqueues:
            if id == connection_uuid:
                queue.put(msg)
    
    def rm_uuid(self, uuid: uuid):
        for i in range(len(self.connqueues)):
            if self.connqueues[i][0] == uuid:
                self.connqueues.pop(i)

    def open(self):
        self.socket.listen()
        while True:
            connection = self.socket.accept()
            new_queue = mp.Queue(CONFIG['system']['max_queue_size'])
            new_conn_uuid = uuid.uuid4()
            self.connqueues.append((new_conn_uuid, new_queue))
            client = Connection(connection, new_conn_uuid, self.broker_inqueue, new_queue)
            client.start()