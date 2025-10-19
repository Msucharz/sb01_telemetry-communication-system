import json
from config import CONFIG

class ExperimentLog():
    def __init__(self, topic, timestamp, data):
        self.timestamp = timestamp
        self.topic = topic
        self.data = data

    @classmethod
    def __call__(repr: dict):
        return ExperimentLog(repr['topic'], repr['timestamp'], repr['data'])

    def __str__(self):
        return f"[{self.topic}] @ {self.timestamp}: {self.data}"
    
    def __repr__(self):
        return {'topic': self.topic, 'timestamp': self.timestamp, 'data': self.data}
    

class DB():
    def __init__(self):
        self.db_path = CONFIG['database']['path']

    def push(self, log: ExperimentLog, topic: str):
        with open(self.db_path+topic+'.json') as logger:
            logger.write(log)

    def pull(self, topic: str, timestamp: int):
        with open(self.db_path+topic+'.json') as logger:
            for entry in logger:
                if entry['topic'] == topic and entry['timestamp'] == timestamp:
                    return ExperimentLog(entry)