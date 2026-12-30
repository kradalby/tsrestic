"""Asks for an object many times, leaves the answers unread, and stays there.

usage: hog.py ADDRESS PATH COUNT

Nothing more comes from the client, so the server is done with each connection,
but its network stack still has what was not fetched.
"""

import signal
import socket
import sys

address, path, count = sys.argv[1:]
conns = []
for _ in range(int(count)):
    s = socket.socket()
    # Before the connection, because it decides how much the server may send.
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16384)
    s.connect((address, 80))
    s.sendall(f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
    # The server drops a request whose client leaves before the answer.
    s.recv(1)
    s.shutdown(socket.SHUT_WR)
    conns.append(s)
print("all open", flush=True)
signal.pause()
