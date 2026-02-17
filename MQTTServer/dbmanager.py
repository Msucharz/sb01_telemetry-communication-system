# ======================================
#
#    contains definition of DB Class
#
# ======================================

import csv
import os
from shutil import move
from tempfile import NamedTemporaryFile
from config import CONFIG
from structures import ExperimentLog, CommLog


class DBError(Exception):
    def __init__(self, *args):
        """Database access operation failed
        """
        super().__init__(*args)
    

class DB():
    def __init__(self, logger = None):
        """simple database interface for pushing and pulling experiment data and storing communication logs
        """
        self.db_path = CONFIG['database']['path']
        self.raw_log_path = self.db_path + CONFIG['database']['raw_log_name']
        with open(self.raw_log_path, 'r') as f:
            self.raw_log_size = sum(1 for _ in f)
        if (logger is not None):
            self.logger = logger
            self.verbose = True
        else:
            self.verbose = False


    def log(self, msg: CommLog):
        """push a raw communication log to raw_log

        :param msg: communication log to be stored
        :type msg: CommLog
        """
        if (self.raw_log_size+1 > CONFIG['database']['raw_log_max_lines']):  # remove oldest log
            if (self.verbose):
                self.logger.warning("DB: raw log reached max size, oldest logs will be removed and further logging will be slower, clear old logs!")
            temp_path = None
            with open(self.raw_log_path, 'r') as f_in:
                with NamedTemporaryFile(mode='w', delete=False) as f_out:
                    temp_path = f_out.name
                    next(f_in)  # skip first line
                    for line in f_in:
                        f_out.write(line)
            os.remove(self.raw_log_path)
            move(temp_path, self.raw_log_path)
        with open(self.raw_log_path, 'a') as logger:
            writer_object = csv.writer(logger, delimiter='\t')
            writer_object.writerow(msg.csvify())
            self.raw_log_size += 1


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