import socket
import client
import threading
import random
import time

def pub1():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.connect(("10.42.0.1", 7001))
    publisher = client.Publisher(server, "rngval", 1)
    val = 0
    while True:
        #randval = random.randint(0, 1000000000)
        val += 1 
        publisher.update(str("Hello" + str(val)).encode())
        time.sleep(2)

def sub1():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.connect(("10.42.0.1", 7001))
    subscriber = client.Subscriber(server, "RNG", lambda x: print(f"value recieved!: {int.from_bytes(x)}"), 1)
    subscriber.listen()

if __name__ == "__main__":
    # spawn publisher task
    publisher_handle = threading.Thread(target=pub1)
    publisher_handle.start()

    # spawn subscriber task
    # subscriber_handle = threading.Thread(target=sub1)
    # subscriber_handle.start()

    publisher_handle.join()
    # subscriber_handle.join()
