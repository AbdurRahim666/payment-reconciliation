"""Webhook receiver core: signature check, idempotent storage, order-independent state.

Design rules
  1. Verify HMAC-SHA256 over the RAW request bytes (constant-time compare) before parsing anything.
  2. An event is stored exactly once. Duplicates (same event id, or same logical event re-sent under a
     new id) are acknowledged with 2xx but change nothing.
  3. State is derived from event *timestamps*, never from arrival order, so late events can't
     overwrite newer facts.
  4. We only answer 2xx after the event is durably committed - otherwise the gateway must retry.
  5. A webhook is a *claim*. It never counts as "received money"; only settlements + bank do.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import sqlite3
import threading
from datetime import datetime, timezone
from decimal import Decimal

PAYMENT_EVENTS = {"payment.captured", "payment.failed"}
REFUND_EVENTS = {"refund.processed", "refund.failed"}

SCHEMA = """
CREATE TABLE IF NOT EXISTS events(
  event_id TEXT PRIMARY KEY, logical_key TEXT UNIQUE NOT NULL, type TEXT NOT NULL, gateway TEXT,
  payment_id TEXT, order_id TEXT, refund_id TEXT, amount_p INTEGER, event_time TEXT NOT NULL,
  received_at TEXT NOT NULL, raw TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS payments(
  payment_id TEXT PRIMARY KEY, gateway TEXT, order_id TEXT, amount_p INTEGER,
  captured_at TEXT, failed_at TEXT, status TEXT NOT NULL, status_time TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS refunds(
  refund_id TEXT PRIMARY KEY, gateway TEXT, payment_id TEXT, order_id TEXT, amount_p INTEGER,
  processed_at TEXT, failed_at TEXT, status TEXT NOT NULL, status_time TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS rejected(
  id INTEGER PRIMARY KEY AUTOINCREMENT, received_at TEXT NOT NULL, reason TEXT NOT NULL,
  event_id TEXT, body_sha256 TEXT);
CREATE TABLE IF NOT EXISTS anomalies(
  id INTEGER PRIMARY KEY AUTOINCREMENT, received_at TEXT NOT NULL, kind TEXT NOT NULL,
  event_id TEXT, detail TEXT);
CREATE INDEX IF NOT EXISTS ix_pay_order ON payments(order_id);
CREATE INDEX IF NOT EXISTS ix_ref_order ON refunds(order_id);
"""


def sign(secret: str, body: bytes) -> str:
    return hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def verify(secret: str, body: bytes, header_sig: str | None) -> bool:
    if not header_sig or not secret:
        return False
    sig = header_sig.strip()
    if sig.lower().startswith("sha256="):
        sig = sig[7:]
    return hmac.compare_digest(sign(secret, body), sig.lower())


def _utc_iso(s: str) -> str:
    dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f+00:00")


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f+00:00")


def _paise(v) -> int | None:
    if v is None:
        return None
    return int((Decimal(str(v)) * 100).to_integral_value())


class BadEvent(ValueError):
    pass


def parse_event(body: bytes) -> dict:
    try:
        obj = json.loads(body, parse_float=Decimal)
    except Exception as e:
        raise BadEvent(f"invalid json: {e}")
    if not isinstance(obj, dict) or not isinstance(obj.get("data"), dict):
        raise BadEvent("missing data object")
    for k in ("id", "type", "created_at"):
        if not obj.get(k):
            raise BadEvent(f"missing {k}")
    d = obj["data"]
    try:
        when = _utc_iso(str(obj["created_at"]))
        amount_p = _paise(d.get("amount"))
    except Exception as e:
        raise BadEvent(f"bad timestamp or amount: {e}")
    if amount_p is not None and amount_p < 0:
        raise BadEvent("negative amount")
    return dict(event_id=str(obj["id"]), type=str(obj["type"]), gateway=d.get("gateway"),
                payment_id=None if d.get("payment_id") is None else str(d["payment_id"]),
                order_id=d.get("order_id"), refund_id=d.get("refund_id"), amount_p=amount_p, event_time=when)


def _logical_key(ev: dict) -> str:
    entity = ev["refund_id"] if ev["type"] in REFUND_EVENTS else ev["payment_id"]
    return f"{ev['type']}|{ev['gateway']}|{entity}"


class Store:
    def __init__(self, path: str = "recon.db"):
        self.conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(SCHEMA)
        self.lock = threading.Lock()

    # -- audit -----------------------------------------------------------------------------
    def reject(self, reason: str, event_id: str | None, body: bytes):
        with self.lock:
            self.conn.execute("INSERT INTO rejected(received_at,reason,event_id,body_sha256) VALUES(?,?,?,?)",
                              (_now(), reason, event_id, hashlib.sha256(body).hexdigest()))

    # -- ingest ----------------------------------------------------------------------------
    def ingest(self, body: bytes) -> str:
        """Returns 'stored' | 'duplicate' | 'ignored'. Raises BadEvent for malformed input."""
        ev = parse_event(body)
        if ev["type"] not in PAYMENT_EVENTS | REFUND_EVENTS:
            return "ignored"
        if ev["type"] in PAYMENT_EVENTS and not ev["payment_id"]:
            raise BadEvent("payment event without payment_id")
        if ev["type"] in REFUND_EVENTS and not ev["refund_id"]:
            raise BadEvent("refund event without refund_id")
        key = _logical_key(ev)
        with self.lock:
            c = self.conn
            c.execute("BEGIN IMMEDIATE")
            try:
                prior = c.execute("SELECT event_id, amount_p FROM events WHERE event_id=? OR logical_key=?",
                                  (ev["event_id"], key)).fetchone()
                if prior is not None:
                    if prior["amount_p"] != ev["amount_p"]:
                        c.execute("INSERT INTO anomalies(received_at,kind,event_id,detail) VALUES(?,?,?,?)",
                                  (_now(), "CONFLICTING_DUPLICATE", ev["event_id"],
                                   f"{key}: first amount {prior['amount_p']} vs {ev['amount_p']}"))
                    c.execute("COMMIT")
                    return "duplicate"
                c.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                          (ev["event_id"], key, ev["type"], ev["gateway"], ev["payment_id"], ev["order_id"],
                           ev["refund_id"], ev["amount_p"], ev["event_time"], _now(), body.decode("utf-8", "replace")))
                if ev["type"] in PAYMENT_EVENTS:
                    self._apply_payment(ev)
                else:
                    self._apply_refund(ev)
                c.execute("COMMIT")
                return "stored"
            except Exception:
                c.execute("ROLLBACK")
                raise

    def _apply_payment(self, ev):
        c = self.conn
        row = c.execute("SELECT * FROM payments WHERE payment_id=?", (ev["payment_id"],)).fetchone()
        cap = row["captured_at"] if row else None
        fail = row["failed_at"] if row else None
        if ev["type"] == "payment.captured":
            cap = max(filter(None, [cap, ev["event_time"]]))
        else:
            fail = max(filter(None, [fail, ev["event_time"]]))
        # the latest fact wins; a tie goes to "captured" only if we have evidence it was money-in
        status = "captured" if cap and (not fail or cap >= fail) else "failed"
        status_time = max(filter(None, [cap, fail]))
        order_id = (row["order_id"] if row and row["order_id"] else ev["order_id"])
        amount = (row["amount_p"] if row and row["amount_p"] is not None else ev["amount_p"])
        c.execute("INSERT OR REPLACE INTO payments VALUES(?,?,?,?,?,?,?,?)",
                  (ev["payment_id"], ev["gateway"], order_id, amount, cap, fail, status, status_time))

    def _apply_refund(self, ev):
        c = self.conn
        row = c.execute("SELECT * FROM refunds WHERE refund_id=?", (ev["refund_id"],)).fetchone()
        done = row["processed_at"] if row else None
        fail = row["failed_at"] if row else None
        if ev["type"] == "refund.processed":
            done = max(filter(None, [done, ev["event_time"]]))
        else:
            fail = max(filter(None, [fail, ev["event_time"]]))
        status = "processed" if done and (not fail or done >= fail) else "failed"
        status_time = max(filter(None, [done, fail]))
        c.execute("INSERT OR REPLACE INTO refunds VALUES(?,?,?,?,?,?,?,?,?)",
                  (ev["refund_id"], ev["gateway"], ev["payment_id"] or (row["payment_id"] if row else None),
                   ev["order_id"] or (row["order_id"] if row else None),
                   ev["amount_p"] if ev["amount_p"] is not None else (row["amount_p"] if row else None),
                   done, fail, status, status_time))

    # -- reads -----------------------------------------------------------------------------
    def stats(self) -> dict:
        q = lambda s, *a: self.conn.execute(s, a).fetchone()[0]
        return dict(events=q("SELECT COUNT(*) FROM events"), payments=q("SELECT COUNT(*) FROM payments"),
                    refunds=q("SELECT COUNT(*) FROM refunds"), rejected=q("SELECT COUNT(*) FROM rejected"),
                    anomalies=q("SELECT COUNT(*) FROM anomalies"),
                    captured=q("SELECT COUNT(*) FROM payments WHERE status='captured'"),
                    failed=q("SELECT COUNT(*) FROM payments WHERE status='failed'"))

    def payment(self, pid: str):
        r = self.conn.execute("SELECT * FROM payments WHERE payment_id=?", (pid,)).fetchone()
        return dict(r) if r else None

    def refund(self, rid: str):
        r = self.conn.execute("SELECT * FROM refunds WHERE refund_id=?", (rid,)).fetchone()
        return dict(r) if r else None

    def order(self, oid: str):
        pays = [dict(r) for r in self.conn.execute("SELECT * FROM payments WHERE order_id=? ORDER BY status_time", (oid,))]
        refs = [dict(r) for r in self.conn.execute("SELECT * FROM refunds WHERE order_id=? ORDER BY status_time", (oid,))]
        return pays, refs

    def verified_events(self) -> list[dict]:
        import pandas as pd
        out = []
        for r in self.conn.execute("SELECT type,gateway,payment_id,order_id,amount_p,refund_id,event_time FROM events"):
            out.append(dict(type=r["type"], gateway=r["gateway"], payment_id=r["payment_id"], order_id=r["order_id"],
                            amount_p=r["amount_p"], refund_id=r["refund_id"], at=pd.Timestamp(r["event_time"])))
        return out

    def recent_rejected(self, n: int = 20):
        return [dict(r) for r in self.conn.execute("SELECT * FROM rejected ORDER BY id DESC LIMIT ?", (n,))]
