#!/usr/bin/env python3
"""
Minimal webhook test receiver with constant-time HMAC-SHA256 signature verification.
Expose via a tunnel (e.g., cloudflared/ngrok) since UrlSafety blocks localhost at ingest.

Routes:
  POST /ok        -> 200 OK
  POST /fail-404  -> 404 Not Found
  POST /fail-503  -> 503 Service Unavailable
  POST /slow      -> sleeps 3s, then 200 OK
"""
import hashlib
import hmac
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SECRET = os.environ.get("HMAC_SECRET", "").encode("utf-8")


def verify_signature(sig_header: str, raw_body: bytes) -> str:
    if not SECRET:
        return "SKIPPED (HMAC_SECRET not set)"
    if not sig_header or "t=" not in sig_header or ",v1=" not in sig_header:
        return "INVALID HEADER"
    try:
        t_part, v1_part = sig_header.split(",v1=", 1)
        ts = t_part.split("t=", 1)[1]
        signed = ts.encode("utf-8") + b"." + raw_body
        expected = hmac.new(SECRET, signed, hashlib.sha256).hexdigest()
        return "VALID" if hmac.compare_digest(expected, v1_part) else "MISMATCH"
    except Exception as exc:
        return f"ERROR ({exc})"


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        event_id = self.headers.get("X-Webhook-Event-Id", "-")
        sig = self.headers.get("X-Webhook-Signature", "")
        verdict = verify_signature(sig, body)

        if self.path == "/slow":
            time.sleep(3)
            status = 200
        elif self.path == "/fail-404":
            status = 404
        elif self.path == "/fail-503":
            status = 503
        else:
            status = 200

        print(f"[receiver] {self.path} event={event_id} sig={verdict} -> {status}", flush=True)
        self.send_response(status)
        self.end_headers()

    def log_message(self, format, *args):
        return


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "9000"))
    print(f"Listening on 0.0.0.0:{port} (/ok, /fail-404, /fail-503, /slow)", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
