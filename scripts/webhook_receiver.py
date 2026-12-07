"""A sample webhook receiver: verifies signatures and deduplicates by event id.

    python scripts/webhook_receiver.py --secret whsec_... [--port 9000]

Register it first:  POST /v1/webhook_endpoints {"url": "http://localhost:9000/hooks"}
(from Docker, use http://host.docker.internal:9000/hooks)."""

import argparse
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

from ledger.workers.sender import verify

seen: set[str] = set()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--secret", required=True)
    p.add_argument("--port", type=int, default=9000)
    args = p.parse_args()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            if not verify(args.secret, self.headers.get("Ledger-Signature", ""), body):
                print("REJECTED: bad signature")
                self.send_response(400)
                self.end_headers()
                return
            event = json.loads(body)
            duplicate = event["id"] in seen
            seen.add(event["id"])
            print(f"{'duplicate, ignored' if duplicate else 'received'}: {event['type']} {event['id']}")
            self.send_response(200)
            self.end_headers()

    print(f"listening on :{args.port}")
    HTTPServer(("0.0.0.0", args.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
