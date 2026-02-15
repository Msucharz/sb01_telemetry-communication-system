import socket
import config
from structures import MQTTMsg, MQTTTypes
from threading import Semaphore
from select import select

PacketIdsInUse = set()
PacketIdMutex = Semaphore()

def getPacketId():
    PacketIdMutex.acquire()
    if (len(PacketIdsInUse) == 0):
        pid = 0
    else:
        pid = max(PacketIdsInUse)+1
    PacketIdMutex.release()
    return pid

def releasePacketId(id: int):
    PacketIdMutex.acquire()
    if (id not in PacketIdsInUse):
        raise KeyError("ID not in use")
    else:
        PacketIdsInUse.remove(id)
    PacketIdMutex.release()


class Publisher:
    def __init__(self, socket: socket.socket, topic: str):
        self.topic = topic
        self.socket = socket
        self.data = None
        connect = MQTTMsg(MQTTTypes.CONNECT, None, None)
        self.socket.send(connect.encode())
        while True:
            try:
                recieved = self.socket.recv(1024)
                recieved = MQTTMsg.decode(recieved)
                break
            except TimeoutError:
                pass

    def update(self, data: bytes):
        publish = MQTTMsg(MQTTTypes.PUBLISH, None, getPacketId(), self.topic, data)
        self.socket.send(publish.encode())
        while True:
            try:
                recieved = self.socket.recv(1024)
                recieved = MQTTMsg.decode(recieved)
                break
            except TimeoutError:
                pass

# TODO: make Subscriber