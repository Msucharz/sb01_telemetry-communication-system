# ==========================================================
#        dedicated file for data structure classes
#  (classes that only contain data and serializing methods)
# ==========================================================
from config import CONFIG
import uuid
from io import BytesIO
from enum import Enum, EnumType

class MQTTTypes(Enum):
    CONNECT     = b'\x10'
    CONNACK     = b'\x20'
    PUBLISH     = b'\x30'
    PUBACK      = b'\x40'
    SUBSCRIBE   = b'\x82'
    SUBACK      = b'\x90'
    UNSUBSCRIBE = b'\xa2'
    UNSUBACK    = b'\xb0'
    PINGREQ     = b'\xc0'
    PINGRESP    = b'\xd0'
    DISCONNECT  = b'\xe0'
    AUTH        = b'\xf0'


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
    # this will not be fully compliant with the MQTT5.0 standard as I am a lazy bastard
    # more specifically, I am not touching QoS bytes
    def __init__(self, type: EnumType, connection_uuid: uuid.UUID, packet_id: bytes, topic: str =None, data: bytes =None):
        self.connection_uuid = connection_uuid
        self.type = type
        self.topic = topic
        self.data = data
        self.packet_id = packet_id  # a 2-byte unique integer ID is expected
    

    def encode(self):
        assembly_stream = BytesIO()
        assembly_stream.write(self.type)

        remaining_length = bytearray([]) # will set this later, when this size is known
        variable_header = BytesIO()

        match self.topic:  # will only cover messages that can be sent by the server
            case MQTTTypes.CONNACK:
                variable_header.write(b'\x00')  # pointedly ignoring session continuation and assuming the server is running in Clean State mode with no session perisitence
                variable_header.write(b'\x00')  # success reason code
                #  properties are not needed for this use case, so they will not be implemented
            case MQTTTypes.PUBLISH:
                variable_header.write(self.topic.encode())
                variable_header.write(self.packet_id)
                variable_header.write(self.data)
            case MQTTTypes.PUBACK:
                variable_header.write(self.packet_id)
                variable_header.write(b'\x00')  # success reason code
            case MQTTTypes.SUBACK:
                variable_header.write(self.packet_id)
                variable_header.write('\x00')  # success reason code (technically in the payload, not in the header)
            case MQTTTypes.UNSUBACK:
                variable_header.write(self.packet_id)
                variable_header.write('\x00')  # success reason code (technically in the payload, not in the header)
            case MQTTTypes.PINGRESP:
                pass
    
        length = len(variable_header.getbuffer())

        while True:
            byte = length % 128
            length = length // 128
            
            if length > 0:
                byte |= 0x80  # Set continuation bit
                
            remaining_length.extend(byte.to_bytes())

            if length == 0:
                break
        
        assembly_stream.write(bytes(remaining_length))
        assembly_stream.write(variable_header.read())

        return assembly_stream.read()
        

    @classmethod
    def decode(cls, data: bytes):
        raise NotImplementedError
  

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

