"""FastAPI app: webhook endpoint + reconciliation API + dashboard.

Env vars
  WEBHOOK_SECRET  shared HMAC secret (required)
  DATA_DIR        folder holding the month's files (default: ./data)
  DB_PATH         sqlite file (default: ./recon.db)
  ADMIN_TOKEN     if set, upload/reload endpoints need header  X-Admin-Token
"""
from __future__ import annotations

import io
import os
import shutil
import threading
from pathlib import Path

from fastapi import FastAPI, File, Header, HTTPException, Request, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, Response

from .engine import reconcile
from .loaders import load_dataset
from .webhooks import BadEvent, Store, verify

DATA_DIR = Path(os.environ.get("DATA_DIR", "data"))
DB_PATH = os.environ.get("DB_PATH", "recon.db")
SECRET = os.environ.get("WEBHOOK_SECRET", "")
ADMIN_TOKEN = os.environ.get("ADMIN_TOKEN", "")
ALLOWED_UPLOADS = {
    "store_orders.csv", "razorpay_payments.csv", "cashfree_payments.csv", "refunds.csv", "chargebacks.csv",
    "razorpay_settlements.csv", "cashfree_settlements.csv", "cod_remittances.csv", "bank_statement.csv",
    "webhook_events.jsonl"}

app = FastAPI(title="Payment reconciliation", docs_url="/api/docs", openapi_url="/api/openapi.json")
store = Store(DB_PATH)

_cache_lock = threading.Lock()
_cache = {"key": None, "result": None}
_data_version = [0]


def current_result():
    """Re-run reconciliation only when the files or the set of verified webhook events changed."""
    with _cache_lock:
        key = (_data_version[0], store.stats()["events"])
        if _cache["key"] != key:
            ds = load_dataset(DATA_DIR, webhook_events=None)
            db_events = store.verified_events()
            seen = {e["payment_id"] for e in db_events}
            ds.webhook_events = db_events + [e for e in ds.webhook_events if e["payment_id"] not in seen]
            _cache["result"] = reconcile(ds)
            _cache["key"] = key
        return _cache["result"]


def _admin(token: str | None):
    if ADMIN_TOKEN and token != ADMIN_TOKEN:
        raise HTTPException(401, "admin token required")


# ------------------------------------------------------------------ webhooks
@app.post("/webhooks/payments")
async def webhook(request: Request, x_signature: str | None = Header(default=None),
                  x_event_id: str | None = Header(default=None)):
    body = await request.body()
    if not SECRET:
        raise HTTPException(503, "server has no WEBHOOK_SECRET configured")
    if not verify(SECRET, body, x_signature):
        store.reject("bad or missing signature", x_event_id, body)
        raise HTTPException(401, "invalid signature")
    try:
        outcome = store.ingest(body)
    except BadEvent as e:
        store.reject(f"malformed: {e}", x_event_id, body)
        raise HTTPException(400, str(e))
    return {"status": outcome}


# ------------------------------------------------------------------ API
def _money(p):
    return round(p / 100, 2)


@app.get("/health")
def health():
    return {"ok": True}


@app.get("/api/summary")
def summary():
    r = current_result()
    t, b = r.tieout, r.bank_tieout
    ex = r.exceptions
    by_type = (ex.groupby("issue_type").agg(count=("amount_p", "size"), amount_p=("amount_p", "sum"))
               .reset_index().sort_values("amount_p", ascending=False))
    return dict(
        meta=r.meta,
        orders=dict(expected=_money(t["expected_p"]), received=_money(t["received_p"]),
                    in_transit=_money(t["in_transit_p"]), exceptions=_money(t["shortfall_p"]), ties=t["ties"],
                    breakdown={k: _money(v) for k, v in t["breakdown_p"].items()},
                    next_period_payments=t["next_period_payments"], next_period_amount=_money(t["next_period_p"])),
        bank=dict(gross=_money(b["gross_p"]), fees=_money(b["fees_p"]), gst=_money(b["gst_p"]),
                  refunds=_money(b["refunds_p"]), disputes=_money(b["disputes_p"]), net_settled=_money(b["net_p"]),
                  in_bank=_money(b["bank_credited_p"]), missing=_money(b["missing_p"]),
                  short=_money(b["short_p"]), in_transit=_money(b["in_transit_p"]), ties=b["ties"],
                  cod_remitted=_money(b["cod_remitted_p"]), cod_in_bank=_money(b["cod_in_bank_p"])),
        exception_count=int(len(ex)),
        by_type=[dict(issue_type=x.issue_type, count=int(x.count), amount=_money(int(x.amount_p)))
                 for x in by_type.itertuples()],
        resolved_count=int(len(r.resolved)),
        webhooks=store.stats())


@app.get("/api/exceptions")
def exceptions(issue_type: str | None = None, priority: str | None = None, q: str | None = None):
    ex = current_result().exceptions
    if issue_type:
        ex = ex[ex.issue_type == issue_type]
    if priority:
        ex = ex[ex.priority == priority.upper()]
    if q:
        ql = q.lower()
        ex = ex[ex.apply(lambda r: ql in f"{r.order_id} {r.payment_id} {r.explanation}".lower(), axis=1)]
    return ex[["priority", "issue_type", "order_id", "payment_id", "amount", "explanation", "impact"]].to_dict("records")


@app.get("/api/exceptions.csv")
@app.get("/exceptions.csv")
def exceptions_csv():
    buf = io.StringIO()
    current_result().exceptions_csv().to_csv(buf, index=False)
    return Response(buf.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition": 'attachment; filename="exceptions.csv"'})


@app.get("/api/resolved")
def resolved():
    return current_result().resolved.to_dict("records")


@app.get("/api/payments/{payment_id}")
def get_payment(payment_id: str):
    p = store.payment(payment_id)
    if not p:
        raise HTTPException(404, "no verified webhook seen for this payment")
    p["amount"] = _money(p["amount_p"]) if p["amount_p"] is not None else None
    p["note"] = "webhook state only - money counts as received once it appears in a settlement and the bank"
    return p


@app.get("/api/refunds/{refund_id}")
def get_refund(refund_id: str):
    r = store.refund(refund_id)
    if not r:
        raise HTTPException(404, "no verified webhook seen for this refund")
    r["amount"] = _money(r["amount_p"]) if r["amount_p"] is not None else None
    return r


@app.get("/api/orders/{order_id}")
def get_order(order_id: str):
    pays, refs = store.order(order_id)
    res = current_result()
    ex = res.exceptions[res.exceptions.order_id == order_id]
    return dict(order_id=order_id, webhook_payments=pays, webhook_refunds=refs,
                exceptions=ex[["issue_type", "amount", "explanation"]].to_dict("records"))


@app.get("/api/webhooks/stats")
def webhook_stats():
    return dict(stats=store.stats(), recent_rejected=store.recent_rejected())


@app.post("/api/upload")
async def upload(files: list[UploadFile] = File(...), x_admin_token: str | None = Header(default=None)):
    """Drop in a new month's files (same file names). Re-runs reconciliation, no code change."""
    _admin(x_admin_token)
    saved = []
    tmp = DATA_DIR.with_name(DATA_DIR.name + "_incoming")
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    for f in files:
        name = Path(f.filename or "").name
        if name not in ALLOWED_UPLOADS:
            shutil.rmtree(tmp, ignore_errors=True)
            raise HTTPException(400, f"unexpected file name {name!r}; expected one of {sorted(ALLOWED_UPLOADS)}")
        (tmp / name).write_bytes(await f.read())
        saved.append(name)
    for name in ALLOWED_UPLOADS - set(saved):      # keep anything not re-uploaded
        if (DATA_DIR / name).exists():
            shutil.copy(DATA_DIR / name, tmp / name)
    try:
        reconcile(load_dataset(tmp))               # validate before replacing live data
    except Exception as e:
        shutil.rmtree(tmp, ignore_errors=True)
        raise HTTPException(400, f"files could not be reconciled: {e}")
    shutil.rmtree(DATA_DIR, ignore_errors=True)
    tmp.rename(DATA_DIR)
    _data_version[0] += 1
    return {"saved": saved}


@app.post("/api/reload")
def reload(x_admin_token: str | None = Header(default=None)):
    _admin(x_admin_token)
    _data_version[0] += 1
    return {"ok": True}


# ------------------------------------------------------------------ dashboard
@app.get("/", response_class=HTMLResponse)
def dashboard():
    return (Path(__file__).with_name("dashboard.html")).read_text()
