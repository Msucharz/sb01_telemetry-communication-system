import socket
import config
from structures import MQTTMsg, MQTTTypes, MQTTError
from select import select
import time

def get_msg():
    msg_type = input("Enter message type as hex string: ")
    msg_type = bytes.fromhex(msg_type)
    topic = input("Enter topic: ")
    try:
        packet_id = int(input("Enter packet ID (0-65535): "))
    except ValueError:
        packet_id = None
    payload = input("Enter payload: ")
    if msg_type not in MQTTTypes.all_types:
        raise ValueError("Invalid message type")
    return MQTTMsg(msg_type, None, packet_id.to_bytes(2, 'big') if packet_id else None, topic if topic else None, payload.encode() if payload else None)

if __name__ == "__main__":
    addr = config.CONFIG['system']['server_addr']
    port = config.CONFIG['system']['server_socket_number']
    client_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client_sock.connect((addr, port))
    print(f"Connected to server at {addr}:{port}")
    while True:
        msg = get_msg()
        print(f"Finalized message bytes: {msg.encode()}")
        client_sock.send(msg.encode())
        if msg.type == MQTTTypes.DISCONNECT:
            client_sock.close()
            break
        time.sleep(1)
        while client_sock in select([client_sock], [], [], 0.1)[0]:
            response = client_sock.recv(1024)
            print(f"Received from server: {MQTTMsg.decode(response).stringify()}")