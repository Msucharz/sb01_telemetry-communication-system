import socket
import multiprocessing as mp
from connectionmanager import Server, Connection, MQTTMsg
from dbmanager import ExperimentLog, CommLog, DB
from config import CONFIG


class MQTTBroker(mp.Process):
    def __init__(self):
        self.database = DB()
        self.input_queue = mp.Queue(CONFIG['system']['max_connections'])
        self.server = Server(self.input_queue)

    def run(self):
        while True:
            message = self.input_queue.get()
            self.database.log(message, "communication_log.csv")
            # interpret message and execute
            pass
