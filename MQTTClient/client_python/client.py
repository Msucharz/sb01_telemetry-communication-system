import socket
import time
from structures import MQTTMsg, MQTTTypes, MQTTError
from threading import Semaphore
from typing import Callable

PacketIdsInUse = set()
PacketIdMutex = Semaphore()

def getPacketId():
    PacketIdMutex.acquire()
    if (len(PacketIdsInUse) == 0):
        pid = 0
    else:
        pid = max(PacketIdsInUse)+1
    PacketIdMutex.release()
    return pid.to_bytes(2, 'big')

def releasePacketId(id: int | bytes):
    PacketIdMutex.acquire()
    if isinstance(id, bytes):
        id = int.from_bytes(id)
    if (id not in PacketIdsInUse):
        raise KeyError("ID not in use")
    else:
        PacketIdsInUse.remove(id)
    PacketIdMutex.release()


class Publisher:
    def __init__(self, socket: socket.socket, topic: str, delay: float = 0):
        """
        MQTT Publisher class
        
        :param socket: A socket object connected to a broker
        :type socket: socket.socket
        :param topic: the name of the topic this publisher will publish to
        :type topic: str
        :param delay: how long to wait between retries when awaiting data from broker
        :type delay: float
        """
        self.topic = topic
        self.socket = socket
        self.data = None
        self.delay = delay
        connect = MQTTMsg(MQTTTypes.CONNECT, None, None)
        print("sending CONNECT")
        self.socket.send(connect.encode())
        while True:
            print("waiting for CONNACK...")
            try:
                recieved = self.socket.recv(1024)
                recieved = MQTTMsg.decode(recieved)
                print("CONNACK recieved!")
                if (recieved.type != MQTTTypes.CONNACK):
                    raise MQTTError(f"Expected CONNACK, got {MQTTTypes.string_by_value(recieved.type)}")
                break
            except TimeoutError:
                time.sleep(self.delay)

    def update(self, data: bytes):
        publish = MQTTMsg(MQTTTypes.PUBLISH, None, getPacketId(), self.topic, data)
        print(f"sending PUBLISH with data: {data}")
        self.socket.send(publish.encode())
        while True:
            print("waiting for PUBACK...")
            try:
                recieved = self.socket.recv(1024)
                recieved = MQTTMsg.decode(recieved)
                print("PUBACK recieved!")
                if (recieved.type != MQTTTypes.PUBACK):
                    raise MQTTError(f"Expected PUBACK, got {MQTTTypes.string_by_value(recieved.type)}")
                break
            except TimeoutError:
                time.sleep(self.delay)


class Subscriber:
    def __init__(self, socket: socket.socket, topic: str, callback: Callable[[bytes], None], delay: float = 0):
        """
        MQTT Subscriber class
        
        :param socket: A socket object connected to a broker
        :type socket: socket.socket
        :param topic: the name of the topic this subscriber will listen on
        :type topic: str
        :param callback: a callback function that will be called every time new data is collected
        :type callback: Callable[[bytes], None]
        :param delay: how long to wait between retries when awaiting data from broker
        :type delay: float
        """
        self.topic = topic
        self.socket = socket
        self.callback = callback
        self.delay = delay
        connect = MQTTMsg(MQTTTypes.CONNECT, None, None)
        print("sending CONNECT")
        self.socket.send(connect.encode())
        while True:
            print("waiting for CONNACK...")
            try:
                recieved = self.socket.recv(1024)
                recieved = MQTTMsg.decode(recieved)
                print("CONNACK recieved!")
                if (recieved.type != MQTTTypes.CONNACK):
                    raise MQTTError(f"Expected CONNACK, got {MQTTTypes.string_by_value(recieved.type)}")
                break
            except TimeoutError:
                time.sleep(self.delay)

        subscribe = MQTTMsg(MQTTTypes.SUBSCRIBE, None, getPacketId(), topic)
        print("sending SUBSCRIBE")
        self.socket.send(subscribe.encode())
        while True:
            print("waiting for SUBACK...")
            try:
                recieved = self.socket.recv(1024)
                recieved = MQTTMsg.decode(recieved)
                print("SUBACK recieved!")
                if (recieved.type != MQTTTypes.SUBACK):
                    raise MQTTError(f"Expected SUBACK, got {MQTTTypes.string_by_value(recieved.type)}")
                break
            except TimeoutError:
                time.sleep(self.delay)
        
    def listen(self):
        print("Waiting for PUBLISH...")
        while True:
            try:
                recieved = self.socket.recv(1024)
                recieved = MQTTMsg.decode(recieved)
                print(f"PUBLISH recieved! new data: {recieved.data}")
                if (recieved.type != MQTTTypes.PUBLISH):
                    raise MQTTError(f"Expected PUBLISH, got {MQTTTypes.string_by_value(recieved.type)}")
                else:
                    self.callback(recieved.data)
                    print("sending PUBACK")
                    response = MQTTMsg(MQTTTypes.PUBACK, None, recieved.packet_id, None, None)
            except TimeoutError:
                time.sleep(self.delay)