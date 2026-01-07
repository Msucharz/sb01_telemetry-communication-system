import socket
import io

unixsock = socket.socket(family=socket.AF_UNIX, type=socket.SOCK_STREAM)

unixsock.connect("./unix_socket")

buffer  = io.BytesIO()
buffer.write(b'\x4d')
buffer.write(b'\x4e')

unixsock.send(buffer.read())
print(unixsock.recv(1024))