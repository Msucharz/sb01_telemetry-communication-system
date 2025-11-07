import socket
import config
from select import select
import time

if __name__ == "__main__":
    addr = config.CONFIG['system']['server_addr']
    port = config.CONFIG['system']['server_socket_number']
    client_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client_sock.connect((addr, port))
    print(f"Connected to server at {addr}:{port}")
    submsg = "SUBSCRIBE;NULL;abc;NULL"
    client_sock.send(submsg.encode())
    while True:
        while client_sock in select([client_sock], [], [], 0.1)[0]:
            response = client_sock.recv(1024)
            print(f"Received from server: {response.decode()}")