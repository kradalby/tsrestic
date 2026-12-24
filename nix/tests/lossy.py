"""Relays to a server, and loses the answer to an upload on request.

usage: lossy.py PORT TARGET FLAG

While the file FLAG exists, the next answer to a POST of data is dropped with
its connection, and FLAG is removed.
"""

import os
import re
import socket
import sys
import threading

port, target, flag = sys.argv[1:]
host, _, target_port = target.rpartition(":")
UPLOAD = re.compile(rb"POST /\S+/data/")


def relay(client):
    server = socket.create_connection((host, int(target_port)))
    upload = False

    def answers():
        while data := server.recv(65536):
            if upload and os.path.exists(flag):
                os.remove(flag)
                break
            client.sendall(data)
        for s in (client, server):
            s.shutdown(socket.SHUT_RDWR)

    threading.Thread(target=answers, daemon=True).start()
    while data := client.recv(65536):
        if re.match(rb"[A-Z]+ /", data):
            upload = bool(UPLOAD.match(data))
        server.sendall(data)
    server.shutdown(socket.SHUT_WR)


listener = socket.create_server(("127.0.0.1", int(port)))
while True:
    threading.Thread(target=relay, args=(listener.accept()[0],), daemon=True).start()
