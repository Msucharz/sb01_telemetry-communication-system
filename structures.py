# ==========================================================
#        dedicated file for data structure classes
#  (classes that only contain data and serializing methods)
# ==========================================================
from config import CONFIG
import uuid
import pickle # will not be needed in the future

class ExperimentLog():
    def __init__(self, topic, timestamp, data):
        """class representing an experiment log

        :param topic: the topic corresponding to an experiment
        :type topic: str
        :param timestamp: the time the log was generated
        :type timestamp: float
        :param data: the data that the experiment generated
        :type data: float
        """
        self.timestamp = timestamp
        self.topic = topic
        self.data = data

    @classmethod
    def from_dict(cls, repr: dict):
        """creates an ExperimentLog object from an appropriately formatted dictionary (for importing from csv)

        :param repr: dictionary representation of object
        :type repr: dict
        :return: a newly created ExperimentLog object
        :rtype: ExperimentLog
        """
        return ExperimentLog(repr['timestamp'], repr['topic'], repr['data'])

    def __str__(self):
        return f"[@{self.timestamp}] {self.topic}: {self.data}"
    
    def csvify(self):
        """returns the ExperimentLog object in a format understood by python csv writer

        :return: a list to be passed into csv.writer for storing
        :rtype: list[str]
        """
        return [str(self.timestamp), self.topic, str(self.data)]


class CommLog():
    def __init__(self, direction, timestamp, payload):
        """represents a low-level communication log

        :param direction: represents which way the message was past (eg. 'Broker->Connection')
        :type direction: srt
        :param timestamp: the time the message was logged
        :type timestamp: float
        :param payload: the content of the logged message
        :type payload: str **(WARNING! WILL BE bytestream IN THE FUTURE)**
        """
        self.direction = direction
        self.timestamp = timestamp
        self.payload = payload

    @classmethod
    def from_dict(cls, repr: dict):
        """creates an CommLog object from an appropriately formatted dictionary (for importing from csv)

        :param repr: dictionary representation of object
        :type repr: dict
        :return: a newly created CommLog object
        :rtype: CommLog
        """
        return CommLog(repr['direction'], repr['timestamp'], repr['payload'])

    def __str__(self):
        return f"[@{self.direction}] {self.timestamp} {self.payload}"
    
    def csvify(self):
        """returns the CommLog object in a format understood by python csv writer

        :return: a list to be passed into csv.writer for storing
        :rtype: list[str]
        """
        return [self.direction, str(self.timestamp), self.payload]
    

class MQTTMsg():
    # this will be rewritten to function on bytestreams, integers and floats in the future so no documentation yet
    def __init__(self, type: str, connection_uuid: uuid.UUID, topic=None, data=None):
        self.connection_uuid = connection_uuid
        if type not in CONFIG['system']['MQTT_accepted_message_types']:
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
  

class Topic:
    def __init__(self, name: str):
        """represents an MQTT topic, stores last topic value and subscriber uuid's

        :param name: topic name
        :type name: str
        """
        self.name = name
        self.last_data = None
        self.subscribers = []

    def add_subscriber(self, uuid):
        """adds a new subscriber

        :param uuid: uuid of new subscriber
        :type uuid: uuid.UUID
        :return: error code: 0 - new subscriber added; 1 - specified uuid not found
        :rtype: int
        """
        if uuid not in self.subscribers:
            self.subscribers.append(uuid)
            return 0
        return -1

    def remove_subscriber(self, uuid):
        """removes a subscriber specified via uuid

        :param uuid: uuid of subscriber to be removed
        :type uuid: uuid.UUID
        :return: error code: 0 - subscriber successfully removed; 1 - specified uuid not found
        :rtype: int
        """
        if uuid in self.subscribers:
            self.subscribers.remove(uuid)
            return 0
        return -1
    
    def update_data(self, data):
        self.last_data = data