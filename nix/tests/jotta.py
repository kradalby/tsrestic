"""Takes login tokens as Jotta does, and says so for each.

usage: jotta.py PORT
"""

import http.server
import json
import sys

port = int(sys.argv[1])


class Handler(http.server.BaseHTTPRequestHandler):
    def answer(self, body):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def do_GET(self):
        self.answer({"token_endpoint": f"http://127.0.0.1:{port}/token"})

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        print("token spent", flush=True)
        self.answer({"access_token": "a", "refresh_token": "r", "expires_in": 3600})


http.server.HTTPServer(("127.0.0.1", port), Handler).serve_forever()
