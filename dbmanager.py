import csv
from config import CONFIG


class DBError(Exception):
    def __init__(self, *args):
        super().__init__(*args)


class ExperimentLog():
    def __init__(self, topic, timestamp, data):
        self.timestamp = timestamp
        self.topic = topic
        self.data = data

    @classmethod
    def from_dict(cls, repr: dict):
        return ExperimentLog(repr['timestamp'], repr['topic'], repr['data'])

    def __str__(self):
        return f"[@{self.timestamp}] {self.topic}: {self.data}"
    
    def csvify(self):
        return [str(self.timestamp), self.topic, str(self.data)]


class CommLog():
    def __init__(self, direction, timestamp, payload):
        self.direction = direction
        self.timestamp = timestamp
        self.payload = payload

    @classmethod
    def from_dict(cls, repr: dict):
        return CommLog(repr['direction'], repr['timestamp'], repr['payload'])

    def __str__(self):
        return f"[@{self.direction}] {self.timestamp} {self.payload}"
    
    def csvify(self):
        return [self.direction, str(self.timestamp), self.payload]
    

class DB():
    def __init__(self):
        self.db_path = CONFIG['database']['path']

    def log(self, msg: CommLog | ExperimentLog, log_path: str):
        with open(self.db_path+log_path, 'a') as logger:
            writer_object = csv.writer(logger, delimiter='\t')
            writer_object.writerow(msg.csvify())

    def push(self, log: ExperimentLog, topic: str):
        with open(self.db_path+topic+'.csv', 'a') as logger:
            writer_object = csv.writer(logger, delimiter=';')
            writer_object.writerow(log.csvify())

    def pull(self, topic: str, timestamp: int):
        with open(self.db_path+topic+'.csv', 'r') as logger:
            reader_object = csv.DictReader(logger, ['timestamp', 'topic', 'data'], delimiter=';')
            for row in reader_object:
                if row['timestamp'] == timestamp and row['topic'] == topic:
                    return ExperimentLog.from_dict(row)
            raise(DBError("no data found at this timestamp"))