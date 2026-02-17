# ==========================================================
#        dedicated file for data structure classes
#  (classes that only contain data and serializing methods)
# ==========================================================
from config import CONFIG
import uuid
from io import BytesIO
from enum import Enum, EnumType

class MQTTError(Exception):
    """
    Generic Exception related to the MQTT standard
    """
    def __init__(self, *args):
        super().__init__(*args)



class MQTTTypes:
    CONNECT     = b'\x10'
    CONNACK     = b'\x20'
    PUBLISH     = b'\x30'
    PUBACK      = b'\x40'
    # not using QoS so skipping PUBREC, PUBREL, PUBCOMP
    SUBSCRIBE   = b'\x82'
    SUBACK      = b'\x90'
    UNSUBSCRIBE = b'\xa2'
    UNSUBACK    = b'\xb0'
    PINGREQ     = b'\xc0'
    PINGRESP    = b'\xd0'
    DISCONNECT  = b'\xe0'
    AUTH        = b'\xf0'
    all_types = [CONNECT, CONNACK, PUBLISH, PUBACK, SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK, PINGREQ, PINGRESP, DISCONNECT, AUTH]

    def string_by_value(byte: bytes):
        """
        Converts a bytes value back into it's corresponding message type, and returns it as string
        
        :param byte: Byte representation of MQTT message type
        :type byte: bytes
        :return: String representation of MQTT message type
        :rtype: str
        """
        if len(byte) > 1:
            raise ValueError("Only 1 byte values are accepted")
        match byte:
            case MQTTTypes.CONNECT:
                return "CONNECT"
            case MQTTTypes.CONNACK:
                return "CONNACK"
            case MQTTTypes.PUBLISH:
                return "PUBLISH"
            case MQTTTypes.PUBACK:
                return "PUBACK"
            case MQTTTypes.SUBSCRIBE:
                return "SUBSCRIBE"
            case MQTTTypes.SUBACK:
                return "SUBACK"
            case MQTTTypes.UNSUBSCRIBE:
                return "UNSUBSCRIBE"
            case MQTTTypes.UNSUBACK:
                return "UNSUBACK"
            case MQTTTypes.PINGREQ:
                return "PINGREQ"
            case MQTTTypes.PINGRESP:
                return "PINGRESP"
            case MQTTTypes.DISCONNECT:
                return "DISCONNECT"
            case MQTTTypes.AUTH:
                return "AUTH"
            case _:
                if (byte[0] & 0xf0) == MQTTTypes.PUBLISH:
                    return "PUBLISH"
                elif byte in [b'\x50', b'\x62', b'\x70']:
                    raise MQTTError("Unimplemented MQTT message type")
                else:
                    raise MQTTError("Unknown MQTT message type")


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
        return [str(self.timestamp), self.topic, "\'" + str(self.data) + "\'"]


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
        return [self.direction, str(self.timestamp), "\'" + str(self.payload) + "\'"]
    

class MQTTMsg():
    """
    Represents a single message in MQTT standard
    """
    # this will not be fully compliant with the MQTT5.0 standard as I am a lazy bastard
    # more specifically, I am not touching QoS bytes and probably not implementing properties nor authentication
    def __init__(self, type: EnumType, connection_uuid: uuid.UUID, packet_id: bytes, topic: str =None, data: bytes =None):
        self.connection_uuid = connection_uuid
        self.type = type
        self.topic = topic
        self.data = data
        self.packet_id = packet_id  # a 2-byte unique integer ID is expected
    

    def encode(self):
        """
        Serializes the MQTTMsg into a bytes object according to (loosely based on) MQTT 5.0 spec

        :return: bytes object representation of MQTTMsg
        :rtype: bytes
        """
        assembly_array = bytearray([])
        assembly_array.extend(self.type)

        remaining_length = bytearray([]) # will set this later, when this size is known
        variable_header = bytearray([])

        match self.type:  # will cover all message types, ones not sent by the server are encoded for transporting through IPC queues
            case MQTTTypes.CONNECT:
                variable_header.extend(b'\x00\x04MQTT')  # protocol name
                variable_header.extend(b'\x05')  # protocol level 5
                variable_header.extend(b'\x02')  # connect flags (clean start only, no authentification, no will)
                variable_header.extend(b'\x00\x00') # no automatic keepalive, will probably still do it manually clientside
            case MQTTTypes.CONNACK:
                variable_header.extend(b'\x00')  # pointedly ignoring session continuation and assuming the server is running in Clean State mode with no session perisitence
                variable_header.extend(b'\x00')  # success reason code
            case MQTTTypes.PUBLISH:
                variable_header.extend(len(self.topic).to_bytes(2, 'big'))
                variable_header.extend(self.topic.encode())
                variable_header.extend(self.packet_id)
                variable_header.extend(b'\x00') # property length 0
                variable_header.extend(self.data)
            case MQTTTypes.PUBACK:
                variable_header.extend(self.packet_id)
                variable_header.extend(b'\x00')  # success reason code
            case MQTTTypes.SUBSCRIBE:
                variable_header.extend(self.packet_id)
                variable_header.extend(b'\x00') # property length 0
                variable_header.extend(len(self.topic).to_bytes(2, 'big'))
                variable_header.extend(self.topic.encode())
                variable_header.extend(b'\x00')  # QoS 0, no No Local, no Retain As Published, Retain Handling 0
            case MQTTTypes.SUBACK:
                variable_header.extend(self.packet_id)
                variable_header.extend(b'\x00')  # success reason code (technically in the payload, not in the header)
            case MQTTTypes.UNSUBSCRIBE:
                variable_header.extend(self.packet_id)
                variable_header.extend(b'\x00') # property length 0
                variable_header.extend(len(self.topic).to_bytes(2, 'big'))
                variable_header.extend(self.topic.encode())
            case MQTTTypes.UNSUBACK:
                variable_header.extend(self.packet_id)
                variable_header.extend(b'\x00')  # success reason code (technically in the payload, not in the header)
            case MQTTTypes.PINGREQ:
                pass
            case MQTTTypes.PINGRESP:
                pass
            case MQTTTypes.DISCONNECT:
                variable_header.extend(b'\x00')  # success reason code
            case MQTTTypes.AUTH:
                variable_header.extend(b'\x00')  # success reason code
    
        length = len(variable_header)

        while True:
            byte = length % 128
            length = length // 128
            
            if length > 0:
                byte |= 0x80  # Set continuation bit
                
            remaining_length.extend(byte.to_bytes())

            if length == 0 or len(remaining_length) >= 4:
                break
        
        assembly_array.extend(remaining_length)
        assembly_array.extend(variable_header)
        
        return bytes(assembly_array)
        

    @classmethod
    def decode(cls, data: bytes) -> 'MQTTMsg':
        """
        Tries to deserialize a bytes object into MQTTMsg
        
        :param data: Source bytes object
        :type data: bytes
        :return: Deserialized MQTT message
        :rtype: MQTTMsg
        """
        input_stream = BytesIO(data)
        msg_type = input_stream.read(1)
        if msg_type not in MQTTTypes.all_types:
            if (msg_type & 0xf0) != MQTTTypes.PUBLISH:
                raise MQTTError("Invalid MQTT message type")
            else:
                msg_type = MQTTTypes.PUBLISH
        # read remaining length
        multiplier = 1
        value = 0
        while True:
            byte = int.from_bytes(input_stream.read(1))
            value += (byte & 0x7F) * multiplier
            if (byte & 0x80) == 0:
                break
            multiplier *= 128
        remaining_length = value
        # read variable header and payload
        match msg_type:
            case MQTTTypes.CONNECT:
                # check packet structure
                prefix = input_stream.read(10)
                if prefix != b'\x00\x04MQTT\x05\x02\x00\x00':
                    raise MQTTError("Invalid CONNECT packet structure")
                return MQTTMsg(msg_type, None, None)
            
            case MQTTTypes.CONNACK:
                # no important data to read
                return MQTTMsg(msg_type, None, None)
            
            case MQTTTypes.PUBLISH:
                # get topic
                topic_length = int.from_bytes(input_stream.read(2), 'big')
                topic = input_stream.read(topic_length).decode()
                packet_id = input_stream.read(2)
                input_stream.read(1)  # property length 0
                payload = input_stream.read(remaining_length - topic_length - 5)
                return MQTTMsg(msg_type, None, packet_id, topic, payload)
            
            case MQTTTypes.PUBACK:
                packet_id = input_stream.read(2)
                return MQTTMsg(msg_type, None, packet_id)
            
            case MQTTTypes.SUBSCRIBE:
                packet_id = input_stream.read(2)
                input_stream.read(1)  # property length 0
                topic_length = int.from_bytes(input_stream.read(2), 'big')
                topic = input_stream.read(topic_length).decode()
                return MQTTMsg(msg_type, None, packet_id, topic)
            
            case MQTTTypes.SUBACK:
                packet_id = input_stream.read(2)
                return MQTTMsg(msg_type, None, packet_id)
            
            case MQTTTypes.UNSUBSCRIBE:
                packet_id = input_stream.read(2)
                input_stream.read(1)  # property length 0
                topic_length = int.from_bytes(input_stream.read(2), 'big')
                topic = input_stream.read(topic_length).decode()
                return MQTTMsg(msg_type, None, packet_id, topic)
            
            case MQTTTypes.UNSUBACK:
                packet_id = input_stream.read(2)
                return MQTTMsg(msg_type, None, packet_id)
            
            case MQTTTypes.PINGREQ:
                return MQTTMsg(msg_type, None, None)
            
            case MQTTTypes.PINGRESP:
                return MQTTMsg(msg_type, None, None)
            
            case MQTTTypes.DISCONNECT:
                if (input_stream.read(1) == b'\x00'):
                    return MQTTMsg(msg_type, None, None)
                else:
                    raise MQTTError("Nonzero reason code of DISCONNECT")

            case MQTTTypes.AUTH:
                if (input_stream.read(1) == b'\x00'):
                    return MQTTMsg(msg_type, None, None)
                else:
                    raise MQTTError("Nonzero reason code of AUTH")
    

    def stringify(self) -> str:
        """
        Returns a string representation of an MQTTMsg object, mostly for logging
        
        :return: String representation of called MQTTMsg object
        :rtype: str
        """
        universal = (f"{MQTTTypes.string_by_value(self.type)}: cUID - {self.connection_uuid}; ")
        match self.type:
            case MQTTTypes.CONNECT:
                pass
            case MQTTTypes.CONNACK:
                pass
            case MQTTTypes.PUBLISH:
                universal += f"pID - {self.packet_id}; topic - {self.topic}; payload - {self.data}"
            case MQTTTypes.PUBACK:
                universal += f"pID - {self.packet_id}"
            case MQTTTypes.SUBSCRIBE:
                universal += f"pID - {self.packet_id}; topic - {self.topic}"
            case MQTTTypes.SUBACK:
                universal += f"pID - {self.packet_id}"
            case MQTTTypes.UNSUBSCRIBE:
                universal += f"pID - {self.packet_id}; topic - {self.topic}"
            case MQTTTypes.UNSUBACK:
                universal += f"pID - {self.packet_id}"
            case MQTTTypes.PINGREQ:
                pass
            case MQTTTypes.PINGRESP:
                pass
            case MQTTTypes.DISCONNECT:
                pass
            case MQTTTypes.AUTH:
                pass
            case _:
                raise MQTTError("Unknown message type")
        return universal

  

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
        """
        Updates the value under this topic
        
        :param data: New data
        """
        self.last_data = data

    def get_data(self):
        """
        Returns current data under topic
        """
        return self.last_data
    
    def __eq__(self, value):
        if isinstance(value, Topic):
            return (self.last_data == value.last_data)
        else:
            return (self.last_data == value)

