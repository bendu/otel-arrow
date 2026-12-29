# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

"""OTLP/HTTP demo sink. Change /tmp/mode to ack, once, nack or hold."""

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
        print(f"received {receipt}", flush=True)
        deadline = time.monotonic() + 30
        while True:
            with MODE_LOCK:
                mode = MODE.read_text().strip()
                if mode == "once":
                    MODE.write_text("hold")
                    break
                if mode != "hold" or time.monotonic() >= deadline:
                    break
            time.sleep(0.1)
        ack = mode in ("ack", "once")
        print(f"{'ack' if ack else 'nack'} {receipt}", flush=True)
        self.send_response(200 if ack else 503)
        self.send_header("Content-Type", "application/x-protobuf")
        self.send_header("Content-Length", "0")
        self.end_headers()


MODE.write_text("hold")
ThreadingHTTPServer(("0.0.0.0", 4318), Handler).serve_forever()
