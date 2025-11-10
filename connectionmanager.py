# =======================================
#
#    contains definitions of Connection
#           and Server classes, 
#         everything TCP is here
#
# =======================================

import socket
import uuid
import logging
import multiprocessing as mp
from config import CONFIG
import select
import time
from structures import MQTTMsg


class Connection(mp.Process):
    def __init__(self, client_socket: socket.socket, uuid: uuid, broker_input_queue: mp.Queue, broker_output_queue: mp.Queue, verbose: bool = False):
        """represents an outside connection, manages the socket session and serves as an abstraction layer for the broker, as well as automatically answers a few basic messages.
        
        :param client_socket: an open session socket connected to the MQTT client
        :type client_socket: socket.socket
        :param uuid: unique ID
        :type uuid: uuid
        :param broker_input_queue: 1-way queue for relaying messages to Broker
        :type broker_input_queue: mp.Queue
        :param broker_output_queue: 1-way queue for recieving messages from Broker (mediated by Server class)
        :type broker_output_queue: mp.Queue
        :param verbose: write debug messages, defaults to False
        :type verbose: bool, optional
        """
        super().__init__()
        self.verbose = verbose
        if self.verbose:
            self.logger = mp.log_to_stderr(level=logging.DEBUG)
        self.uuid = uuid
        self.sock = client_socket
        self.broker_input_queue = broker_input_queue
        self.broker_output_queue = broker_output_queue


    def is_connected(self):
        """checks if socket is still connected. OBSOLETE, use select.select()

        :return: True if socket is still connected, False if not
        :rtype: bool
        """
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
        """sends bytes to client

        :param message: message to be sent to client
        :type message: bytes
        """
        self.sock.send(message)


    def client_recv(self):
        """recieve message from client. May throw any socket related exception

        :return: message to be recieved
        :rtype: bytes
        """
        return self.sock.recv(1024)
    

    def close_socket(self):
        """closes client socket
        """
        self.sock.close()


    def run(self):
        """starts Connection process, listens for messages from client and relays them to Broker, listens for messages from Broker and relays them to the client
        """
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
    def __init__(self, broker_input_queue: mp.Queue, broker_output_queue: mp.Queue, verbose: bool = False):
        """handles accepting incoming connections and managing Connection objects

        :param broker_input_queue: 1-way message queue for **Communication->Broker** communication
        :type broker_input_queue: mp.Queue
        :param broker_output_queue: 1-way message queue for **Broker->Server** communication
        :type broker_output_queue: mp.Queue
        :param verbose: propagates the verbosity setting from Broker, defaults to False
        :type verbose: bool, optional
        """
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
        """sends message to Connection specified by uuid

        :param connection_uuid: uuid of the Connection object the message will be sent to
        :type connection_uuid: uuid.UUID
        :param msg: the message to be sent to the specified Connection object
        :type msg: bytes
        :return: error code: 0 - message sent correctly; 1 - specified uuid not found
        :rtype: int
        """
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
        """removes Connection object specified by uuid from Server's internal connection list

        :param uuid: uuid of Connection object to be removed
        :type uuid: uuid.UUID
        :return: error code: 0 - Connection object removed correctly; 1 - specified uuid not found
        :rtype: int
        """
        if self.verbose:
            self.logger.debug(f"[{self.__class__.__name__}]: Removing Connection@{uuid} from server...")
        for i in range(len(self.connqueues)):
            if self.connqueues[i][0] == uuid:
                self.connqueues.pop(i)
                return 0
        if self.verbose:
            self.logger.debug(f"[{self.__class__.__name__}]: Connection@{uuid} not found!")
        return -1


    def run(self):
        """starts Server process, opens server socket and starts managing message message propagation
        """
        if self.verbose:
            self.logger.debug(f"[{self.__class__.__name__}]: Starting server on {self.address}:{self.socknum}...")

        self.socket.listen()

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


