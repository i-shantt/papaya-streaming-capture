"""Tiny local HTTP server that replays canned provider responses (no network)."""
import json, struct, threading, zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def eventstream_frame(event_type, payload, message_type="event"):
    headers = b""
    for name, value in ((":event-type", event_type), (":content-type", "application/json"), (":message-type", message_type)):
        n, v = name.encode(), value.encode()
        headers += struct.pack("!B", len(n)) + n + b"\x07" + struct.pack("!H", len(v)) + v
    body = json.dumps(payload).encode()
    total = 12 + len(headers) + len(body) + 4
    prelude = struct.pack("!II", total, len(headers))
    prelude += struct.pack("!I", zlib.crc32(prelude) & 0xFFFFFFFF)
    message = prelude + headers + body
    return message + struct.pack("!I", zlib.crc32(message) & 0xFFFFFFFF)


class MockServer:
    def __init__(self):
        self.routes = {}  # path-substring -> (status, content_type, bytes)
        self.requests = []
        server = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_POST(self):
                length = int(self.headers.get("content-length") or 0)
                body = self.rfile.read(length) if length else b""
                server.requests.append((self.path, body))
                for key, (status, ctype, payload) in server.routes.items():
                    if key in self.path:
                        self.send_response(status)
                        self.send_header("content-type", ctype)
                        self.send_header("content-length", str(len(payload)))
                        self.end_headers()
                        self.wfile.write(payload)
                        return
                self.send_response(404)
                self.send_header("content-length", "0")
                self.end_headers()

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def route(self, key, payload, content_type="text/event-stream", status=200):
        self.routes[key] = (status, content_type, payload if isinstance(payload, bytes) else payload.encode())

    def close(self):
        self.httpd.shutdown()
