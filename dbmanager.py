# ======================================
#
#    contains definition of DB Class
#
# ======================================

import csv
from config import CONFIG
from structures import ExperimentLog, CommLog


class DBError(Exception):
    def __init__(self, *args):
        """Database access operation failed
        """
        super().__init__(*args)
    

class DB():
    def __init__(self):
        """simple database interface for pushing and pulling experiment data and storing communication logs
        """
        self.db_path = CONFIG['database']['path']


    def log(self, msg: CommLog, log_path: str):
        """push a raw communication log to database logfile

        :param msg: communication log to be stored
        :type msg: CommLog
        :param log_path: logfile path
        :type log_path: str
        """
        with open(self.db_path+log_path, 'a') as logger:
            writer_object = csv.writer(logger, delimiter='\t')
            writer_object.writerow(msg.csvify())


    def push(self, log: ExperimentLog, topic: str):
        """push experiment log to appropriate file

        :param log: the log to be stored
        :type log: ExperimentLog
        :param topic: the MQTT topic that the experiment log is tied to
        :type topic: str
        """
        with open(self.db_path+topic+'.csv', 'a') as logger:
            writer_object = csv.writer(logger, delimiter=';')
            writer_object.writerow(log.csvify())


    def pull(self, topic: str, timestamp: int):
        """pull experiment data from selected topic

        :param topic: MQTT topic corresponding to the data
        :type topic: str
        :param timestamp: the time at which the data was stored
        :type timestamp: int
        :return: requested experiment data
        :rtype: ExperimentLog
        """
        with open(self.db_path+topic+'.csv', 'r') as logger:
            reader_object = csv.DictReader(logger, ['timestamp', 'topic', 'data'], delimiter=';')
            for row in reader_object:
                if row['timestamp'] == timestamp and row['topic'] == topic:
                    return ExperimentLog.from_dict(row)
            raise(DBError("no data found at this timestamp"))