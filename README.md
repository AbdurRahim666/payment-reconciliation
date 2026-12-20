# Payment reconciliation

Finds every rupee that went missing between **store orders → gateway payments → settlements → bank**
(and **COD orders → courier remittances → bank**), live from signed webhooks.

```
python -m recon.cli --data data --out output        # writes output/exceptions.csv
WEBHOOK_SECRET=xxx uvicorn recon.app:app --port 8000 # dashboard + webhook endpoint
python -m pytest -q tests                           # 26 tests
```

Dashboard: `/`  ·  Webhook: `POST /webhooks/payments`  ·  CSV: `/exceptions.csv`  ·  API docs: `/api/docs`

## The result on November 2026

| | |
|---|---|
| Expected (5,000 orders) | ₹54,80,521.05 |
| Received, bank-confirmed | ₹51,91,336.20 |
| In transit (COD not yet due) | ₹1,85,327.35 |
| Shortfall exceptions | ₹1,03,857.50 |

`expected = received + in transit + shortfall exceptions` ties **to the paisa**. A second tie-out
runs on the gateway cash: gross − fees − GST − refunds − chargebacks = net owed = bank credits + missing + short.

51 exceptions in `output/exceptions.csv`, biggest first: one Razorpay settlement (₹79,720.43) never reached the bank,
10 COD orders with no cash after 10+ days, 4 double charges not refunded, 5 orders marked paid with only failed payments,
7 captured payments never settled, 6 payments for orders that don't exist, 5 under-captured payments, 5 short COD
remittances, 4 failed refunds the store thinks succeeded, a ₹250 short Cashfree credit, 3 chargebacks.

## How it works

1. **Loaders** (`recon/loaders.py`) turn every file into **integer paise** and **timezone-aware** timestamps.
   Razorpay is paise/UTC, Cashfree is rupees/IST; money is parsed with `Decimal`, never floats.
2. **Ledger** (`recon/engine.py`): one row per payment attempt. Settlements and webhooks top up payments missing from an export.
3. **One rule per problem**. Every order lands in exactly one bucket (received / in transit / exception), which is why the totals tie.
4. **Webhooks** (`recon/webhooks.py`): verified, idempotent, order-independent (below).
5. **Dashboard + API** (`recon/app.py`). New month: upload the same-named files on the dashboard (or drop them in `DATA_DIR` and `POST /api/reload`). No code change.

## Webhook behaviour

| Situation | What happens |
|---|---|
| Bad / missing signature (the emitter's forged ₹99,999 event) | `401`, nothing stored, logged in `rejected` |
| Same event delivered twice, or re-sent under a new event ID | `200 duplicate`, state unchanged |
| Events arrive out of order | State comes from **event timestamps**, not arrival order |
| Malformed body (valid signature) | `400` |
| Our DB write fails | non-2xx, so the gateway retries; `2xx` is only sent after commit |
| A refund fails / a duplicate capture arrives | Flows into the same rules, so it appears as an exception before month-end files |
| A webhook says "captured" | Recorded, but **never counts as money received**; only settlement + bank do |

Replaying the full emitter file (3,740 requests incl. duplicates, reordering and the forgery) gives exactly 3,619 stored events,
3,571 payments and 48 refunds whose statuses all match the source file; a second replay with a different seed changes nothing.

## Traps in the data and how they're handled

- **Razorpay export is the UTC month**, so 22 payments made 00:00-05:30 IST on 1 Nov are missing from it (they're in settlements and webhooks).
  They are *not* flagged as unpaid. The export also contains 9 payments from 1 Dec IST, which are next month, so they are excluded, not "unknown orders".
- **Duplicate charges that were already refunded** (4) are listed in `resolved_not_exceptions.csv`, not as exceptions.
- **Won disputes** are not expected as deductions. Disputes opened after the data ends (19 and 22 Dec) can't have been deducted yet.
- **Replacement orders** (`payment_method=none`) need no payment.
- COD cash is "in transit" until 10 days after delivery, then it becomes an exception.

## Judgement calls (change in `recon/engine.py` top)

- `INCLUDE_DISPUTES = True`: open/lost chargebacks are listed because money was taken back or is at risk. Set `False` to drop them.
- `SETTLEMENT_SLA_DAYS=2`, `SETTLEMENT_GRACE_DAYS=1`, `COD_REMIT_DAYS=10`, `BANK_LAG_DAYS=1`.
- `as_of` defaults to the latest date in the bank/settlement/remittance files.
- Priority: HIGH = missing money in bank or ≥ ₹5,000; MEDIUM = ≥ ₹1,000 or a shortfall; LOW = the rest.

## Not covered

- Partial / split COD remittances across several batches for one order.
- Multi-currency, and orders that straddle months in both directions.
- Auth on the dashboard (only upload/reload accept an `ADMIN_TOKEN`).
- Replay protection by timestamp window (historical replays would break it), so event IDs are the guard instead.

## Deploy

`Dockerfile` included. Set `WEBHOOK_SECRET` (and `ADMIN_TOKEN`), keep **one worker** (SQLite and an in-process cache),
mount a volume for `/app/state`, and point the emitter at `https://<host>/webhooks/payments`.
