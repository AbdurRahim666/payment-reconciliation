import json
import os
import sqlite3

os.environ["WEBHOOK_SECRET"] = "testsecret"
os.environ["DB_PATH"] = ":memory:"
os.environ["DATA_DIR"] = os.path.join(os.path.dirname(__file__), "..", "data")

import pytest
from fastapi.testclient import TestClient

from recon import app as appmod
from recon.webhooks import Store, sign, verify, parse_event, BadEvent


def ev(eid, typ, at, pid="pay_1", oid="PG1", amt=799.2, **extra):
    d = dict(gateway="razorpay", payment_id=pid, order_id=oid, amount=amt, **extra)
    return dict(id=eid, type=typ, created_at=at, data=d)


def body(e):
    return json.dumps(e, separators=(",", ":")).encode()


def test_signature_rules():
    b = b'{"a":1}'
    assert verify("s", b, sign("s", b))
    assert verify("s", b, "sha256=" + sign("s", b))
    assert not verify("s", b, sign("other", b))
    assert not verify("s", b, None)
    assert not verify("s", b, "")
    assert not verify("", b, sign("", b))             # no secret configured -> never valid
    assert not verify("s", b + b" ", sign("s", b))    # body tampered


def test_duplicate_is_acknowledged_once():
    s = Store(":memory:")
    e = ev("e1", "payment.captured", "2026-11-01T10:00:00+05:30")
    assert s.ingest(body(e)) == "stored"
    assert s.ingest(body(e)) == "duplicate"
    # same logical event re-sent under a different event id (a replay with another seed)
    e2 = dict(e, id="other")
    assert s.ingest(body(e2)) == "duplicate"
    assert s.stats()["events"] == 1


def test_out_of_order_does_not_change_final_state():
    cap = ev("c", "payment.captured", "2026-11-01T10:00:05+05:30")
    fail = ev("f", "payment.failed", "2026-11-01T10:00:01+05:30")
    a, b = Store(":memory:"), Store(":memory:")
    a.ingest(body(fail)); a.ingest(body(cap))
    b.ingest(body(cap)); b.ingest(body(fail))       # the older 'failed' arrives late
    assert a.payment("pay_1")["status"] == b.payment("pay_1")["status"] == "captured"


def test_refund_before_payment_and_late_failure():
    s = Store(":memory:")
    r_ok = dict(id="r1", type="refund.processed", created_at="2026-11-02T10:00:00+05:30",
                data=dict(gateway="razorpay", payment_id="pay_1", order_id="PG1", amount=100, refund_id="rf1"))
    r_fail = dict(id="r0", type="refund.failed", created_at="2026-11-02T09:00:00+05:30", data=r_ok["data"])
    s.ingest(body(r_ok)); s.ingest(body(r_fail))
    assert s.refund("rf1")["status"] == "processed"
    s.ingest(body(ev("c", "payment.captured", "2026-11-01T10:00:00+05:30")))
    pays, refs = s.order("PG1")
    assert len(pays) == 1 and len(refs) == 1


def test_amount_is_exact_paise():
    s = Store(":memory:")
    s.ingest(body(ev("a", "payment.captured", "2026-11-01T10:00:00+05:30", amt=0.29)))
    assert s.payment("pay_1")["amount_p"] == 29


@pytest.mark.parametrize("bad", [b"not json", b"[]", b'{"id":"x"}', b'{"id":"x","type":"payment.captured","created_at":"zzz","data":{}}'])
def test_malformed_rejected(bad):
    with pytest.raises(BadEvent):
        parse_event(bad)


def test_http_endpoint_end_to_end():
    c = TestClient(appmod.app)
    e = ev("evt_http_1", "payment.captured", "2026-11-01T10:00:00+05:30", pid="pay_http", oid="PG9")
    b = body(e)
    assert c.post("/webhooks/payments", content=b, headers={"X-Signature": sign("testsecret", b)}).status_code == 200
    r = c.post("/webhooks/payments", content=b, headers={"X-Signature": sign("testsecret", b)})
    assert r.status_code == 200 and r.json()["status"] == "duplicate"
    assert c.post("/webhooks/payments", content=b, headers={"X-Signature": sign("wrong", b)}).status_code == 401
    assert c.post("/webhooks/payments", content=b).status_code == 401
    bad = b"not json"
    assert c.post("/webhooks/payments", content=bad, headers={"X-Signature": sign("testsecret", bad)}).status_code == 400
    assert c.get("/api/payments/pay_http").json()["status"] == "captured"
    st = c.get("/api/webhooks/stats").json()["stats"]
    assert st["events"] == 1 and st["rejected"] == 3


def test_api_serves_reconciliation():
    c = TestClient(appmod.app)
    s = c.get("/api/summary").json()
    assert s["orders"]["ties"] and s["bank"]["ties"]
    csv = c.get("/exceptions.csv").text.splitlines()
    assert csv[0] == "issue_type,order_id,payment_id,amount,explanation"
    assert c.get("/").status_code == 200
