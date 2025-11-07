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
    while True:
        msg = input("Enter message to send (or 'exit' to quit): ")
        if msg.lower() == 'exit':
            client_sock.send(b'DISCONNECT;NULL;0;NULL')
            client_sock.close()
            break
        client_sock.send(msg.encode())
        time.sleep(2)
        while client_sock in select([client_sock], [], [], 0.1)[0]:
            response = client_sock.recv(1024)
            print(f"Received from server: {response.decode()}")