"""Outbox relay and webhook sender: signed, retried, dead-lettered, at-least-once."""

import json
import threading
import time
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from ledger.config import get_settings
from ledger.workers.relay import outbox_lag_seconds, relay_once
from ledger.workers.sender import _claim, backoff_seconds, send_once, sign, verify


class Receiver:
    """A local HTTP endpoint that records requests and answers with a chosen status code."""

    def __init__(self):
        self.requests = []
        self.status = 200
        receiver = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                receiver.requests.append({"headers": dict(self.headers), "body": body})
                self.send_response(receiver.status)
                self.end_headers()

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}/hooks"

    def close(self):
        self.server.shutdown()


@pytest.fixture
def receiver():
    r = Receiver()
    yield r
    r.close()


@pytest.fixture
def endpoint(api, receiver):
    r = api.post("/v1/webhook_endpoints", {"url": receiver.url}, key=False)
    assert r.status_code == 201
    return r.json()


def _deliveries(conn):
    return conn.execute("SELECT * FROM webhook_deliveries ORDER BY id").fetchall()


def test_events_are_delivered_signed(api, funded, endpoint, receiver, conn, pool):
    api.transfer(funded["a"], funded["b"], 123)
    assert relay_once(conn) > 0
    assert outbox_lag_seconds(conn) == 0
    settings = get_settings()
    while send_once(pool, settings):
        pass
    transfer_events = [json.loads(r["body"]) for r in receiver.requests
                       if json.loads(r["body"])["type"] == "transfer.posted"]
    assert any(e["data"]["amount"] == 123 for e in transfer_events)
    for req in receiver.requests:
        h = req["headers"]
        assert verify(endpoint["secret"], h["Ledger-Signature"], req["body"])
        assert h["Ledger-Event-Id"] == json.loads(req["body"])["id"]
    assert all(d["status"] == "delivered" for d in _deliveries(conn))


def test_failed_delivery_backs_off_then_dead_letters(api, funded, endpoint, receiver, conn, pool):
    receiver.status = 500
    api.transfer(funded["a"], funded["b"], 1)
    relay_once(conn)
    settings = replace(get_settings(), webhook_max_attempts=2, webhook_base_delay_seconds=60)

    send_once(pool, settings)
    after_first = {d["status"] for d in _deliveries(conn)}
    assert after_first == {"pending"}
    assert all(d["attempts"] == 1 and d["last_status_code"] == 500 for d in _deliveries(conn))
    assert send_once(pool, settings) == 0  # backing off: nothing is due yet

    conn.execute("UPDATE webhook_deliveries SET next_attempt_at = now()")
    send_once(pool, settings)
    assert {d["status"] for d in _deliveries(conn)} == {"dead"}


def test_a_crashed_sender_does_not_lose_deliveries(api, funded, endpoint, receiver, conn, pool):
    """Claim deliveries, then 'crash' before sending. Once the lease runs out, they are sent."""
    api.transfer(funded["a"], funded["b"], 1)
    relay_once(conn)
    claimed = _claim(conn, batch=50, lease_seconds=1)
    assert claimed and not receiver.requests
    time.sleep(1.2)
    send_once(pool, get_settings())
    assert len(receiver.requests) == len(claimed)


def test_relay_does_not_duplicate_deliveries(api, funded, endpoint, conn):
    api.transfer(funded["a"], funded["b"], 1)
    relay_once(conn)
    conn.execute("UPDATE outbox SET published_at = NULL")  # pretend the relay ran again after a crash
    relay_once(conn)
    rows = conn.execute("SELECT event_id, count(*) AS n FROM webhook_deliveries GROUP BY event_id").fetchall()
    assert rows and all(r["n"] == 1 for r in rows)


def test_signature_verification():
    body = b'{"id":"evt_1"}'
    ts = int(time.time())
    header = sign("whsec_test", ts, body)
    assert verify("whsec_test", header, body)
    assert not verify("whsec_test", header, body + b" ")       # tampered body
    assert not verify("whsec_other", header, body)              # wrong secret
    assert not verify("whsec_test", sign("whsec_test", ts - 3600, body), body)  # replayed old message
    assert not verify("whsec_test", "garbage", body)


def test_backoff_grows_and_is_capped():
    delays = [backoff_seconds(n, base=2, cap=100) for n in range(1, 12)]
    assert 1 <= delays[0] <= 2
    assert all(50 <= d <= 100 for d in delays[7:])
