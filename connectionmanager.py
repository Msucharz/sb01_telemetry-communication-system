import socket
import pickle
import uuid
import logging
import multiprocessing as mp
from config import CONFIG
import select
import time
MQTT_accepted_message_types = ["CONNECT", "CONNACK", "SUBSCRIBE", "SUBACK", "UNSUBSCRIBE", "UNSUBACK", "PUBLISH", "PUBACK", "DISCONNECT", "PINGREQ", "PINGRESP", "INCORR"]

class MQTTMsg():
    """simple class which represents an MQTT message
    """
    # if this wasn't python I could implement the messages according to the MQTT specification, but that requires bitwise operations, so strings it is
    def __init__(self, type: str, connection_uuid: uuid.UUID, topic=None, data=None):
        self.connection_uuid = connection_uuid
        if type not in MQTT_accepted_message_types:
            raise(ValueError(f"Unknown MQTT message type: {type}"))
        self.type = type
        self.topic = topic
        self.data = data
        if self.type == "PUBLISH":
            if data is None:
                raise(ValueError("message is of type PUBLISH but no data was given"))
            elif topic is None:
                raise(ValueError("message is of type PUBLISH but no topic was given"))
        elif self.type == "SUBSCRIBE":
            if topic is None:
                raise(ValueError("message is of type SUBSCRIBE but no topic was given"))
    
    def pickle(self):
        return pickle.dumps(self)
    
    def encode_to_str(self):
        return self.type+";"+str(self.connection_uuid)+";"+(self.topic if self.topic is not None else "NULL")+";"+(str(self.data) if self.data is not None else "NULL")

    @classmethod
    def unpickle(cls, data):
        return pickle.loads(data)
    
    @classmethod
    def decode_from_str(cls, data: str):
        values = data.split(";", 3)
        try:
            temp = values[3]
        except IndexError:
            raise(ValueError("Malformed MQTT message string"))
        return cls(values[0], values[1], topic=values[2], data=values[3])
        

class Connection(mp.Process):
    def __init__(self, client_socket: socket.socket, uuid: uuid, broker_input_queue: mp.Queue, broker_output_queue: mp.Queue, verbose: bool = False):
        super().__init__()
        self.verbose = verbose
        if self.verbose:
            self.logger = mp.log_to_stderr(level=logging.DEBUG)
        self.uuid = uuid
        self.sock = client_socket
        self.broker_input_queue = broker_input_queue
        self.broker_output_queue = broker_output_queue

    def is_connected(self):
        try:
            data = self.sock.recv(16, socket.MSG_DONTWAIT | socket.MSG_PEEK)
            if len(data) == 0:
                return False
        except BlockingIOError:
            return True
        except ConnectionResetError:
            return True
        return True

    def client_send(self, message: bytes):
        self.sock.send(message)

    def client_recv(self):
        return self.sock.recv(1024)
    
    def close_socket(self):
        self.sock.close()

    def run(self):
        self.logger.debug(f" [Connection@{self.uuid}]: Started connection process.")
        while True:
            if self.sock in select.select([self.sock],[],[], 0.5)[0]:
                msg = self.sock.recv(1024)
                if self.verbose:
                    self.logger.debug(f"[Connection@{self.uuid}]: Received message: {msg.decode()}")
                message = MQTTMsg("INCORR", self.uuid)  # default to INCORR in case of malformed message
                try:
                    message = MQTTMsg.decode_from_str(msg.decode())
                except ValueError:
                    self.logger.debug(f"[Connection@{self.uuid}]: Malformed MQTT message received, sending INCORR...")
                    self.broker_input_queue.put(MQTTMsg("INCORR", self.uuid).pickle())
                message.connection_uuid = self.uuid  # inbound connections will not have a UUID, so we set it here
                match message.type:
                    case "CONNECT":
                        self.client_send(MQTTMsg("CONNACK").encode_to_str().encode())
                    case "DISCONNECT":
                        self.close_socket()
                        self.broker_input_queue.put(message.pickle())
                        break
                    case _:
                        self.broker_input_queue.put(message.pickle())
            else:
                self.logger.debug(f"[Connection@{self.uuid}]: No data received, checking broker output queue...")
                while not self.broker_output_queue.empty():
                    broker_output = MQTTMsg.unpickle(self.broker_output_queue.get())
                    broker_output = broker_output.encode_to_str()
                    self.logger.debug(f"[Connection@{self.uuid}]: Sending message from broker to client: {broker_output}")
                    self.client_send(broker_output.encode())
                time.sleep(0.5)


class Server(mp.Process):
    def __init__(self, broker_input_queue, broker_output_queue, verbose: bool = False):
        super().__init__()
        self.verbose = verbose
        if self.verbose:
            self.logger = mp.log_to_stderr(level=logging.DEBUG)
        self.broker_inqueue = broker_input_queue
        self.broker_outqueue = broker_output_queue
        self.address = CONFIG['system']['server_addr']
        self.socknum = CONFIG['system']['server_socket_number']
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.settimeout(CONFIG['system']['server_tickrate'])
        try:
            self.socket.bind((self.address, self.socknum))
        except OSError:
            self.logger.debug(f"[{self.__class__.__name__}]: Could not bind to {self.address}:{self.socknum}, address already in use?")
            raise
        self.connqueues = []
    
    def sendto(self, connection_uuid: uuid.UUID, msg: bytes):
        if self.verbose:
            self.logger.debug(f"[{self.__class__.__name__}]: Sending message to Connection@{connection_uuid}: {MQTTMsg.unpickle(msg).encode_to_str()}")
        for (id, queue) in self.connqueues:
            if id == connection_uuid:
                queue.put(msg)
                return 0

        if self.verbose:
            self.logger.debug(f"[{self.__class__.__name__}]: Connection@{connection_uuid} not found!")
        return -1  # uuid not found
    
    def rm_uuid(self, uuid: uuid.UUID):
        if self.verbose:
            self.logger.debug(f"[{self.__class__.__name__}]: Removing Connection@{uuid} from server...")
        for i in range(len(self.connqueues)):
            if self.connqueues[i][0] == uuid:
                self.connqueues.pop(i)

    def run(self):
        if self.verbose:
            self.logger.debug(f"[{self.__class__.__name__}]: Starting server on {self.address}:{self.socknum}...")

        self.socket.listen()

        if self.verbose:
                self.logger.debug(f"[{self.__class__.__name__}]: Waiting for new connections...")

        while True:
            try:
                connection = self.socket.accept()
                if self.verbose:
                    self.logger.debug(f"[{self.__class__.__name__}]: New connection from {connection[1]}")

                new_queue = mp.Queue(CONFIG['system']['max_queue_size'])
                new_conn_uuid = uuid.uuid4()
                self.connqueues.append((new_conn_uuid, new_queue))
                client = Connection(connection[0], new_conn_uuid, self.broker_inqueue, new_queue, verbose=self.verbose)
                client.start()
            except TimeoutError:
                # handle broker output
                while not self.broker_outqueue.empty():
                    broker_output = MQTTMsg.unpickle(self.broker_outqueue.get())
                    if broker_output.type != "DISCONNECT":
                        if self.verbose:
                            self.logger.debug(f"[{self.__class__.__name__}]: Sending message from broker to Connection@{broker_output.connection_uuid}: {broker_output.encode_to_str()}")
                        self.sendto(broker_output.connection_uuid, broker_output.pickle())
                    else:
                        if self.verbose:
                            self.logger.debug(f"[{self.__class__.__name__}]: Removing disconnected Connection queue @{broker_output.connection_uuid}")
                        self.rm_uuid(broker_output.connection_uuid)


