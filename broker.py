import socket
import multiprocessing as mp
from connectionmanager import ConnectionServer
from dbmanager import ExperimentLog, DB
from experiment import Experiment
from config import CONFIG


class MQTTBroker(mp.Process):
    def __init__(self):
        self.downlink_queue = mp.Queue(CONFIG['system']['max_connections'])
        self.serversocket = ConnectionServer(self.connection_queue)
        self.connections = {}

    def start(self):
        pass
