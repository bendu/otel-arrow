# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

"""OTLP/HTTP demo sink with one-shot acceptance optionally scoped to a pod IP."""

import hashlib
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock

MODE = Path("/tmp/mode")
MODE_LOCK = Lock()


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/v1/logs":
            self.send_error(404)
            return
        body = self.rfile.read(int(self.headers["Content-Length"]))
        receipt = hashlib.sha256(body).hexdigest()
        peer = self.client_address[0]
        print(f"received {receipt} peer={peer}", flush=True)
        deadline = time.monotonic() + 30
        while True:
            with MODE_LOCK:
                mode = MODE.read_text().strip()
                if mode in ("once", f"once:{peer}"):
                    MODE.write_text("hold")
                    mode = "once"
                    break
                if mode in ("ack", "nack") or time.monotonic() >= deadline:
                    break
            time.sleep(0.1)
        ack = mode in ("ack", "once")
        self.send_response(200 if ack else 503)
        self.send_header("Content-Type", "application/x-protobuf")
        self.send_header("Content-Length", "0")
        self.end_headers()
        print(f"{'ack' if ack else 'nack'} {receipt} peer={peer}", flush=True)


MODE.write_text("hold")
ThreadingHTTPServer(("0.0.0.0", 4318), Handler).serve_forever()
