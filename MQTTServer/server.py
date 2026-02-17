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
from pickle import dumps as pickle
from pickle import loads as unpickle
from structures import MQTTMsg, MQTTError, MQTTTypes


class Connection(mp.Process):
    def __init__(self, client_socket: socket.socket, uuid: uuid, broker_input_queue: mp.Queue, broker_output_queue: mp.Queue, verbose: bool = False):
        """represents an outside connection, manages the socket session and serves as an abstraction layer for the broker and ConnectionManager.
        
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


    def is_read_ready(self):
        """
        Checks if there is data to be read from the managed socket
        """
        return select.select([self.sock], [], [], 0)[0] != []
    

    def is_connected(self):
        """
        Checks if the socket session is still alive. This is weirdly hard in python
        """
        self.sock.settimeout(0.01)
        try:
            out = self.sock.recv(16, socket.MSG_PEEK)
            if out == b'':
                return False
            else:
                return True
        except TimeoutError:
            return True
        finally:
            self.sock.settimeout(None)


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
            if self.is_read_ready():
                raw_msg = self.sock.recv(1024)
                try:
                    if self.verbose:
                        self.logger.debug(f"[Connection@{self.uuid}]: Received message: {MQTTMsg.decode(raw_msg).stringify()}")
                    message = MQTTMsg.decode(raw_msg)
                except MQTTError:
                    self.logger.debug(f"[Connection@{self.uuid}]: Malformed MQTT message received, ignoring")
                    continue
                except TypeError:
                    self.logger.debug(f"[Connection@{self.uuid}]: Empty or malformed message received, kill connection")
                    self.close_socket()
                    break
                message.connection_uuid = self.uuid  # inbound connections will not have a UUID, so we set it here
                self.broker_input_queue.put(pickle(message))
            else:
                self.logger.debug(f"[Connection@{self.uuid}]: No data received, checking broker output queue...")
                while not self.broker_output_queue.empty():
                    broker_output = unpickle(self.broker_output_queue.get()).encode()
                    if self.verbose:
                        self.logger.debug(f"[Connection@{self.uuid}]: Sending message from broker to client: {broker_output}")
                    self.client_send(broker_output)
                time.sleep(0.5)



class ConnectionManager:
    def __init__(self, logger = None):
        self.connection_count = 0
        self.connections = {}
        if logger is not None:
            self.logger = logger
            self.verbose = True
        else:
            self.verbose = False

    def create_connection(self, client_socket: socket.socket, broker_input_queue: mp.Queue, broker_output_queue: mp.Queue, verbose: bool = False) -> uuid.UUID:
        """creates a new Connection object and starts its process

        :param client_socket: an open session socket connected to the MQTT client
        :type client_socket: socket.socket
        :param broker_input_queue: 1-way queue for relaying messages to Broker
        :type broker_input_queue: mp.Queue
        :param broker_output_queue: 1-way queue for recieving messages from Broker (mediated by Server class)
        :type broker_output_queue: mp.Queue
        :param verbose: write debug messages, defaults to False
        :type verbose: bool, optional
        :return: uuid of the created Connection object
        :rtype: uuid.UUID
        """
        new_uuid = uuid.uuid4()
        new_connection = Connection(client_socket, new_uuid, broker_input_queue, broker_output_queue, verbose=verbose)
        new_connection.start()
        self.connections[new_uuid] = new_connection
        self.connection_count += 1 
        return new_uuid
    
    def remove_connection(self, connection_uuid: uuid.UUID) -> None:
        """removes Connection object specified by uuid from internal connection list

        :param connection_uuid: uuid of Connection object to be removed
        :type connection_uuid: uuid.UUID
        :raises KeyError: if specified uuid not found
        """
        if connection_uuid in self.connections.keys():
            del self.connections[connection_uuid]
            self.connection_count -= 1
        else:
            raise KeyError(f"Connection with uuid {connection_uuid} not found.")
        
    def get_connection(self, connection_uuid: uuid.UUID) -> Connection:
        """retrieves Connection object specified by uuid from internal connection list

        :param connection_uuid: uuid of Connection object to be retrieved
        :type connection_uuid: uuid.UUID
        :raises KeyError: if specified uuid not found
        :return: Connection object specified by uuid
        :rtype: Connection
        """
        if connection_uuid in self.connections.keys():
            return self.connections[connection_uuid]
        else:
            if self.verbose:
                self.logger.debug(f"current connections: {self.connections.keys()}, requested: {connection_uuid}")
            raise KeyError(f"Connection with uuid {connection_uuid} not found.")
    
    def clear_lost_connections(self) -> None:
        """removes all disconnected Connection objects from internal connection list
        """
        for connection_uuid, connection in list(self.connections.items()):
            if not connection.is_connected():
                if self.verbose:
                    self.logger.debug(f"Connection@{connection_uuid} lost, removing from connection list.")
                del self.connections[connection_uuid]
                self.connection_count -= 1

    def close(self) -> None:
        """closes all Connection objects in internal connection list
        """
        for connection in self.connections.values():
            connection.close_socket()
        self.connections.clear()
    
    def __len__(self):
        return self.connection_count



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
        self.socket.settimeout(1/CONFIG['system']['server_tickrate'])
        try:
            self.socket.bind((self.address, self.socknum))
        except OSError:
            if self.verbose:
                self.logger.debug(f"[{self.__class__.__name__}]: Could not bind to {self.address}:{self.socknum}, address already in use?")
            raise
        self.connections = ConnectionManager(self.logger if self.verbose else None)
    

    def sendto(self, connection_uuid: uuid.UUID, msg: MQTTMsg):
        """sends message to Connection specified by uuid

        :param connection_uuid: uuid of the Connection object the message will be sent to
        :type connection_uuid: uuid.UUID
        :param msg: the message to be sent to the specified Connection object
        :type msg: bytes
        :return: error code: 0 - message sent correctly; 1 - specified uuid not found
        :rtype: int
        """
        if self.verbose:
            self.logger.debug(f"[{self.__class__.__name__}]: Sending message to Connection@{connection_uuid}: {msg}")
        self.connections.clear_lost_connections()
        try:
            self.connections.get_connection(connection_uuid).broker_output_queue.put(pickle(msg))
            return 0
        except KeyError:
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
        self.connections.clear_lost_connections()
        try:
            self.connections.remove_connection(uuid)
            return 0
        except KeyError:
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
                if (len(self.connections) < CONFIG['system']['max_connections']):
                    connection = self.socket.accept()
                    if self.verbose:
                        self.logger.debug(f"[{self.__class__.__name__}]: New connection from {connection[1]}")
                    new_client_queue = mp.Queue(CONFIG['system']['max_queue_size'])
                    self.connections.create_connection(connection[0], self.broker_inqueue, new_client_queue, verbose=self.verbose)
                else:
                    self.logger.debug(f"[{self.__class__.__name__}]: Maximum connections reached!")
                    raise TimeoutError # technically bad practice because exceptions are long and unpredictable, but this is python, efficiency is already out the window
            except TimeoutError:
                self.connections.clear_lost_connections()
                # pass broker messages
                while not self.broker_outqueue.empty():
                    broker_output = unpickle(self.broker_outqueue.get())
                    if broker_output.type != MQTTTypes.DISCONNECT:
                        if self.verbose:
                            self.logger.debug(f"[{self.__class__.__name__}]: Sending message from broker to Connection@{broker_output.connection_uuid}: {broker_output.stringify()}")
                        self.sendto(broker_output.connection_uuid, broker_output)
                    else:
                        if self.verbose:
                            self.logger.debug(f"[{self.__class__.__name__}]: Removing disconnected Connection queue @{broker_output.connection_uuid}")
                        self.rm_uuid(broker_output.connection_uuid)
            time.sleep(1/CONFIG['system']['server_tickrate'])


