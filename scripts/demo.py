"""A 2-minute demo of the ledger's guarantees, for interviews and the README video.

    python scripts/demo.py --api-key sk_...  [--base-url http://localhost:8000]

Shows: a funded account, a transfer, the same request retried 10 times in parallel moving money
once, an overdraft refused, and a hold captured partially."""

import argparse
import uuid
from concurrent.futures import ThreadPoolExecutor

import httpx


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--api-key", required=True)
    p.add_argument("--base-url", default="http://localhost:8000")
    args = p.parse_args()
    h = {"Authorization": f"Bearer {args.api_key}"}
    c = httpx.Client(base_url=args.base_url, headers=h, timeout=10)

    def acc(name, overdraft=False):
        return c.post("/v1/accounts", json={"currency": "INR", "name": name, "allow_overdraft": overdraft}).json()["id"]

    def transfer(src, dst, amount, key=None):
        return c.post("/v1/transfers", json={"from_account": src, "to_account": dst, "amount": amount,
                                             "currency": "INR"},
                      headers={"Idempotency-Key": key or str(uuid.uuid4())})

    def bal(a):
        b = c.get(f"/v1/accounts/{a}/balance").json()
        return f"posted {b['posted']:>8,}  pending {b['pending']:>6,}  available {b['available']:>8,}"

    funding, alice, shop = acc("funding", overdraft=True), acc("alice"), acc("shop")
    transfer(funding, alice, 100_000)
    print("1. Alice funded with 100,000 paise\n   alice:", bal(alice))

    key = str(uuid.uuid4())
    with ThreadPoolExecutor(10) as ex:
        codes = list(ex.map(lambda _: transfer(alice, shop, 2_500, key).status_code, range(10)))
    print(f"\n2. Same 2,500 transfer sent 10 times in parallel with one Idempotency-Key")
    print(f"   response codes: {sorted(codes)}  (201 = done or replayed, 409 = still in progress)")
    print("   alice:", bal(alice), " <- debited once")

    r = transfer(alice, shop, 1_000_000)
    print(f"\n3. Overdraft attempt: HTTP {r.status_code} {r.json()['error']['code']}")

    hold = c.post("/v1/holds", json={"account_id": alice, "amount": 40_000, "currency": "INR"},
                  headers={"Idempotency-Key": str(uuid.uuid4())}).json()
    print("\n4. Hold 40,000 on alice\n   alice:", bal(alice))
    c.post(f"/v1/holds/{hold['id']}/capture", json={"to_account": shop, "amount": 30_000},
           headers={"Idempotency-Key": str(uuid.uuid4())})
    print("   capture 30,000 of it (the other 10,000 is released)\n   alice:", bal(alice))
    print("   shop: ", bal(shop))


if __name__ == "__main__":
    main()
