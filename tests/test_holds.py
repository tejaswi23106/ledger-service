"""Holds: authorize now, capture or void later, expire automatically."""

from ledger import ledger


def _hold(api, account, amount, ttl=None):
    body = {"account_id": account, "amount": amount, "currency": "INR"}
    if ttl:
        body["expires_in_seconds"] = ttl
    return api.post("/v1/holds", body)


def test_hold_reserves_funds(api, funded):
    r = _hold(api, funded["a"], 30_000)
    assert r.status_code == 201 and r.json()["status"] == "active"
    bal = api.balance(funded["a"])
    assert bal["posted"] == 100_000 and bal["pending"] == 30_000 and bal["available"] == 70_000
    # held money can't be spent twice
    assert api.transfer(funded["a"], funded["b"], 70_001).json()["error"]["code"] == "insufficient_funds"


def test_full_capture(api, funded):
    hold = _hold(api, funded["a"], 30_000).json()
    r = api.post(f"/v1/holds/{hold['id']}/capture", {"to_account": funded["b"]})
    assert r.status_code == 201 and r.json()["hold_id"] == hold["id"]
    a, b = api.balance(funded["a"]), api.balance(funded["b"])
    assert (a["posted"], a["pending"], b["posted"]) == (70_000, 0, 130_000)
    assert api.get(f"/v1/holds/{hold['id']}").json()["status"] == "captured"


def test_partial_capture_releases_the_rest(api, funded):
    hold = _hold(api, funded["a"], 30_000).json()
    api.post(f"/v1/holds/{hold['id']}/capture", {"to_account": funded["b"], "amount": 10_000})
    a = api.balance(funded["a"])
    assert (a["posted"], a["pending"], a["available"]) == (90_000, 0, 90_000)


def test_capture_twice_is_refused(api, funded):
    hold = _hold(api, funded["a"], 1_000).json()
    assert api.post(f"/v1/holds/{hold['id']}/capture", {"to_account": funded["b"]}).status_code == 201
    r = api.post(f"/v1/holds/{hold['id']}/capture", {"to_account": funded["b"]})
    assert r.status_code == 422 and r.json()["error"]["code"] == "hold_not_active"


def test_capture_more_than_held_is_refused(api, funded):
    hold = _hold(api, funded["a"], 1_000).json()
    r = api.post(f"/v1/holds/{hold['id']}/capture", {"to_account": funded["b"], "amount": 1_001})
    assert r.status_code == 400 and r.json()["error"]["code"] == "capture_exceeds_hold"


def test_void(api, funded):
    hold = _hold(api, funded["a"], 5_000).json()
    r = api.post(f"/v1/holds/{hold['id']}/void", key=False)
    assert r.status_code == 200 and r.json()["status"] == "voided"
    assert api.balance(funded["a"])["available"] == 100_000


def test_hold_needs_available_funds(api, funded):
    r = _hold(api, funded["a"], 100_001)
    assert r.status_code == 422 and r.json()["error"]["code"] == "insufficient_funds"


def test_expired_holds_are_released_and_cannot_be_captured(api, funded, conn):
    hold = _hold(api, funded["a"], 5_000, ttl=60).json()
    conn.execute("UPDATE holds SET expires_at = now() - interval '1 second' WHERE id = %s", (hold["id"],))
    r = api.post(f"/v1/holds/{hold['id']}/capture", {"to_account": funded["b"]})
    assert r.status_code == 422 and r.json()["error"]["code"] == "hold_expired"
    assert ledger.expire_holds(conn) == 1
    assert api.balance(funded["a"])["available"] == 100_000
    assert api.get(f"/v1/holds/{hold['id']}").json()["status"] == "expired"
