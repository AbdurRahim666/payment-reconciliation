"""Reconciliation engine.

Chain we follow for every rupee:

    prepaid order -> gateway payment -> settlement batch -> bank credit (matched by UTR)
    COD order     -> courier remittance row -> remittance batch -> bank credit (matched by ref)
    refunds / chargebacks -> deducted inside settlement batches

Every order is put in exactly ONE bucket, so that
    expected = received + in transit + shortfall exceptions
holds to the paisa by construction (and is re-checked in tests).
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta

import pandas as pd

from .loaders import Dataset, IST

# ---- policy knobs (everything finance might want to tune lives here) -------------------------
SETTLEMENT_SLA_DAYS = 2        # gateways pay out 1-2 days after capture
SETTLEMENT_GRACE_DAYS = 1      # extra day before we call an unsettled payment "overdue"
BANK_LAG_DAYS = 1              # a settled batch may take a day to show in the bank
COD_REMIT_DAYS = 10            # couriers promise to remit within 10 days of delivery
INCLUDE_DISPUTES = True        # list open/lost chargebacks as exceptions (money at risk / lost)
GATEWAY_BANK_WORDS = ("RAZORPAY", "CASHFREE")

IMPACT_SHORTFALL = "shortfall"   # money we should have but don't
IMPACT_LIABILITY = "liability"   # money we hold / owe that isn't ours (or customer not repaid)
IMPACT_LOSS = "loss"             # money already taken back (chargebacks)


def inr(p: int) -> str:
    return f"₹{p / 100:,.2f}"


@dataclass
class Result:
    exceptions: pd.DataFrame
    resolved: pd.DataFrame
    tieout: dict
    bank_tieout: dict
    meta: dict
    orders: pd.DataFrame = field(default_factory=pd.DataFrame)
    batches: pd.DataFrame = field(default_factory=pd.DataFrame)

    def exceptions_csv(self) -> pd.DataFrame:
        df = self.exceptions[["issue_type", "order_id", "payment_id", "amount", "explanation"]].copy()
        return df


# ------------------------------------------------------------------------------------------------
def _month_bounds(orders: pd.DataFrame):
    first = orders.created_at.min().tz_convert(IST)
    start = pd.Timestamp(year=first.year, month=first.month, day=1, tz=IST)
    end = start + pd.offsets.MonthBegin(1)
    return start, end


def _build_payment_ledger(ds: Dataset) -> pd.DataFrame:
    """Gateway export rows, topped up with payments that only exist in settlements/webhooks.

    The Razorpay export is cut at the UTC month boundary, so a few payments made in the first
    5.5 hours of the IST month are not in it. Settlements are *evidence of receipt*; webhooks only
    tell us order id / time. A webhook alone never makes a payment "received".
    """
    pay = ds.payments.copy()
    known = set(pay.payment_id)
    extra = []

    wh_cap = {}
    wh_fail = {}
    for e in ds.webhook_events:
        if e["type"] == "payment.captured":
            wh_cap.setdefault(e["payment_id"], e)
        elif e["type"] == "payment.failed":
            wh_fail.setdefault(e["payment_id"], e)

    for r in ds.settlements[ds.settlements.kind == "payment"].itertuples():
        if r.entity_id in known:
            continue
        w = wh_cap.get(r.entity_id, {})
        extra.append(dict(payment_id=r.entity_id, gateway=r.gateway, order_id=w.get("order_id"),
                          amount_p=r.amount_p, status="captured", method=None, fee_p=r.fee_p, tax_p=r.tax_p,
                          ts=w.get("at"), source="settlement"))
        known.add(r.entity_id)
    for pid, w in wh_cap.items():
        if pid in known:
            continue
        extra.append(dict(payment_id=pid, gateway=w["gateway"], order_id=w.get("order_id"), amount_p=w["amount_p"],
                          status="captured", method=None, fee_p=0, tax_p=0, ts=w["at"], source="webhook"))
        known.add(pid)
    for pid, w in wh_fail.items():
        if pid in known:
            continue
        extra.append(dict(payment_id=pid, gateway=w["gateway"], order_id=w.get("order_id"), amount_p=w["amount_p"],
                          status="failed", method=None, fee_p=0, tax_p=0, ts=w["at"], source="webhook"))
        known.add(pid)

    if extra:
        pay = pd.concat([pay, pd.DataFrame(extra)], ignore_index=True)
    pay["ts"] = pd.to_datetime(pay.ts, utc=True)
    pay["date_ist"] = pay.ts.dt.tz_convert(IST).dt.date
    return pay


def _refunds_with_webhooks(ds: Dataset) -> pd.DataFrame:
    """Refund file + refunds we only know about from verified webhooks (not in the file yet)."""
    refunds = ds.refunds
    known = set(refunds.refund_id)
    state: dict[str, dict] = {}
    for e in sorted((e for e in ds.webhook_events if e["type"].startswith("refund.")), key=lambda e: e["at"]):
        if e["refund_id"] in known or not e["refund_id"]:
            continue
        state[e["refund_id"]] = dict(          # latest event wins, whatever order they arrived in
            refund_id=e["refund_id"], gateway=e["gateway"], order_id=e["order_id"], payment_id=e["payment_id"],
            amount_p=e["amount_p"], status="processed" if e["type"] == "refund.processed" else "failed",
            created_at=e["at"], source="webhook")
    if not state:
        return refunds
    return pd.concat([refunds, pd.DataFrame(state.values())], ignore_index=True)


def _batches(ds: Dataset, as_of: date) -> pd.DataFrame:
    """One row per settlement batch with bank match status."""
    s = ds.settlements
    g = s.groupby(["gateway", "settlement_id", "utr"], sort=False)
    b = g.agg(settled_on=("settled_on", "first"), net_p=("net_p", "sum"), items=("net_p", "size")).reset_index()
    pay = s[s.kind == "payment"].groupby("settlement_id").agg(
        gross_p=("amount_p", "sum"), fee_p=("fee_p", "sum"), tax_p=("tax_p", "sum"))
    ref = s[s.kind == "refund"].groupby("settlement_id").amount_p.sum().rename("refund_p")
    adj = s[s.kind == "adjustment"].groupby("settlement_id").amount_p.sum().rename("adj_p")
    b = b.merge(pay, left_on="settlement_id", right_index=True, how="left") \
         .merge(ref, left_on="settlement_id", right_index=True, how="left") \
         .merge(adj, left_on="settlement_id", right_index=True, how="left").fillna(
        {"gross_p": 0, "fee_p": 0, "tax_p": 0, "refund_p": 0, "adj_p": 0})

    bank = ds.bank[ds.bank["mode"].notna() & ds.bank.ref.notna()].copy()
    bank["signed_p"] = bank.credit_p.fillna(0) - bank.debit_p.fillna(0)
    by_ref = bank.groupby("ref").agg(bank_p=("signed_p", "sum"), bank_date=("date", "first"))
    b = b.merge(by_ref, left_on="utr", right_index=True, how="left")

    def status(r):
        if pd.isna(r.bank_p):
            return "in_transit" if (as_of - r.settled_on).days <= BANK_LAG_DAYS else "missing"
        return "confirmed" if int(r.bank_p) == int(r.net_p) else "short"
    b["bank_status"] = b.apply(status, axis=1)
    b["diff_p"] = b.apply(lambda r: int(r.net_p - r.bank_p) if pd.notna(r.bank_p) else int(r.net_p), axis=1)
    return b


class _Collector:
    def __init__(self):
        self.rows = []
        self.resolved = []

    def add(self, issue_type, order_id, payment_id, amount_p, explanation, impact):
        self.rows.append(dict(issue_type=issue_type, order_id=order_id or "", payment_id=payment_id or "",
                              amount_p=int(abs(amount_p)), explanation=explanation, impact=impact))

    def add_resolved(self, issue_type, order_id, payment_id, amount_p, explanation):
        self.resolved.append(dict(issue_type=issue_type, order_id=order_id or "", payment_id=payment_id or "",
                                  amount=round(abs(amount_p) / 100, 2), explanation=explanation))


def reconcile(ds: Dataset, as_of: date | None = None) -> Result:
    ds.orders = ds.orders.copy()
    orders = ds.orders
    if as_of is None:
        as_of = max(ds.bank.date.max(), ds.settlements.settled_on.max(), ds.cod.remitted_on.max())
    start, end = _month_bounds(orders)
    pay = _build_payment_ledger(ds)
    batches = _batches(ds, as_of)
    bstat = batches.set_index("settlement_id").bank_status.to_dict()

    # payment -> settlement info
    sp = ds.settlements[ds.settlements.kind == "payment"].drop_duplicates("entity_id").set_index("entity_id")
    settled_batch = sp.settlement_id.to_dict()
    refunds = _refunds_with_webhooks(ds)
    order_ids = set(orders.order_id)
    c = _Collector()

    # ---- split payments into this period / other periods -----------------------------------
    pay["in_period"] = (pay.ts >= start.tz_convert("UTC")) & (pay.ts < end.tz_convert("UTC"))
    pay["known_order"] = pay.order_id.isin(order_ids)
    caps = pay[pay.status == "captured"]
    caps_by_order, fails_by_order = defaultdict(list), defaultdict(list)
    for p in caps.sort_values("ts").itertuples():
        caps_by_order[p.order_id].append(p)
    for p in pay[pay.status == "failed"].sort_values("ts").itertuples():
        fails_by_order[p.order_id].append(p)

    # refunds lookup
    ref_by_payment = defaultdict(list)
    ref_by_order = defaultdict(list)
    for r in refunds.itertuples():
        ref_by_payment[r.payment_id].append(r)
        ref_by_order[r.order_id].append(r)

    buckets = defaultdict(int)  # name -> paise
    order_state = {}            # order_id -> (bucket, note)

    def payment_state(p_row, amount_p):
        """Where is this captured payment's money? -> bucket name"""
        pid = p_row.payment_id
        if pid in settled_batch:
            st = bstat.get(settled_batch[pid])
            if st == "confirmed" or st == "short":
                return "received"
            if st == "in_transit":
                return "in_transit"
            return "exc_batch_missing"
        age = (as_of - p_row.date_ist).days
        if age <= SETTLEMENT_SLA_DAYS + SETTLEMENT_GRACE_DAYS:
            return "in_transit"
        return "exc_not_settled"

    # ---- prepaid & replacement orders -------------------------------------------------------
    for o in orders.itertuples():
        T = int(o.total_p)
        if o.payment_method == "prepaid":
            cs = caps_by_order.get(o.order_id)
            if not cs:
                if o.financial_status not in ("paid", "partially_refunded", "refunded"):
                    continue   # pending / abandoned checkout: nothing was ever promised as paid
                fl = fails_by_order.get(o.order_id)
                pid = fl[-1].payment_id if fl else ""
                c.add("PAID_BUT_NO_PAYMENT", o.order_id, pid, T,
                      f"Store marks order {o.order_id} as paid ({inr(T)}) but {o.gateway} shows no successful payment "
                      f"for it" + (" - only failed attempts." if pid else "."), IMPACT_SHORTFALL)
                buckets["exc_paid_no_payment"] += T
                continue
            primary = cs[0]
            A = int(primary.amount_p)
            eff = min(A, T)
            # duplicates (extra successful payments for the same order)
            for ex in cs[1:]:
                refunded = sum(int(r.amount_p) for r in ref_by_payment.get(ex.payment_id, []) if r.status == "processed")
                if refunded >= int(ex.amount_p):
                    c.add_resolved("DUPLICATE_PAYMENT_REFUNDED", o.order_id, ex.payment_id, ex.amount_p,
                                   f"Customer was charged twice for {o.order_id}; the extra {inr(ex.amount_p)} "
                                   f"({ex.payment_id}) has already been refunded.")
                else:
                    c.add("DUPLICATE_PAYMENT", o.order_id, ex.payment_id, ex.amount_p,
                          f"Customer was charged twice for {o.order_id} - {ex.payment_id} ({inr(ex.amount_p)}) is an "
                          f"extra successful payment and has not been refunded.", IMPACT_LIABILITY)
            if A != T:
                diff = abs(A - T)
                if A < T:
                    c.add("PAYMENT_AMOUNT_MISMATCH", o.order_id, primary.payment_id, diff,
                          f"Order {o.order_id} is worth {inr(T)} but the gateway captured only {inr(A)} "
                          f"- short by {inr(diff)}.", IMPACT_SHORTFALL)
                    buckets["exc_amount_short"] += T - eff
                else:
                    c.add("PAYMENT_AMOUNT_MISMATCH", o.order_id, primary.payment_id, diff,
                          f"Order {o.order_id} is worth {inr(T)} but the gateway captured {inr(A)} "
                          f"- {inr(diff)} too much.", IMPACT_LIABILITY)
            st = payment_state(primary, eff)
            if st == "exc_not_settled":
                c.add("PAYMENT_NOT_SETTLED", o.order_id, primary.payment_id, A,
                      f"{primary.payment_id} ({inr(A)}) was captured on {primary.date_ist} but "
                      f"has not appeared in any {primary.gateway} settlement.", IMPACT_SHORTFALL)
            buckets[st] += eff
            order_state[o.order_id] = st
        elif o.payment_method == "cod":
            pass  # handled below with remittances
        else:  # 'none' = replacement/free order
            cs = caps_by_order.get(o.order_id)
            if cs:
                for ex in cs:
                    c.add("UNEXPECTED_PAYMENT", o.order_id, ex.payment_id, ex.amount_p,
                          f"Order {o.order_id} needs no payment but {ex.payment_id} captured {inr(ex.amount_p)}.",
                          IMPACT_LIABILITY)

    # ---- COD ---------------------------------------------------------------------------------
    cod = ds.cod
    cod_by_order = {r.order_id: r for r in cod.itertuples()}
    bank = ds.bank
    imps = bank[(bank["mode"] == "IMPS") & bank.ref.notna()].copy()
    imps["signed_p"] = imps.credit_p.fillna(0) - imps.debit_p.fillna(0)
    bank_by_ref = imps.groupby("ref").signed_p.sum().to_dict()
    cod_batch_total = cod.groupby("remittance_ref").remitted_p.sum().to_dict()
    cod_batch_ok = {ref: (ref in bank_by_ref and bank_by_ref[ref] == tot) for ref, tot in cod_batch_total.items()}
    reported_cod_batches = set()

    for o in orders[orders.payment_method == "cod"].itertuples():
        T = int(o.total_p)
        r = cod_by_order.get(o.order_id)
        if r is None:
            delivered = o.delivered_at.tz_convert(IST).date() if pd.notna(o.delivered_at) else None
            if delivered and (as_of - delivered).days > COD_REMIT_DAYS:
                c.add("COD_NOT_REMITTED", o.order_id, "", T,
                      f"COD order {o.order_id} ({inr(T)}) was delivered on {delivered} but the courier has sent no "
                      f"cash after {(as_of - delivered).days} days (limit is {COD_REMIT_DAYS}).", IMPACT_SHORTFALL)
                buckets["exc_cod_not_remitted"] += T
            else:
                buckets["in_transit"] += T
            continue
        R = int(r.remitted_p)
        Cc = int(r.collected_p)
        eff = min(R, T)
        if Cc != T:
            c.add("COD_COLLECTION_MISMATCH", o.order_id, r.awb, abs(Cc - T),
                  f"Courier collected {inr(Cc)} for {o.order_id} but the order total is {inr(T)}.",
                  IMPACT_SHORTFALL if Cc < T else IMPACT_LIABILITY)
        if R < T:
            c.add("COD_SHORT_REMITTANCE", o.order_id, r.awb, T - R,
                  f"{r.courier} collected {inr(Cc)} on AWB {r.awb} but remitted only {inr(R)} "
                  f"- short by {inr(T - R)}.", IMPACT_SHORTFALL)
            buckets["exc_cod_short"] += T - R
        delivered = o.delivered_at.tz_convert(IST).date() if pd.notna(o.delivered_at) else None
        if delivered and (r.remitted_on - delivered).days > COD_REMIT_DAYS:
            c.add("COD_LATE_REMITTANCE", o.order_id, r.awb, R,
                  f"{r.courier} remitted {o.order_id} on {r.remitted_on}, {(r.remitted_on - delivered).days} days "
                  f"after delivery (limit {COD_REMIT_DAYS}).", IMPACT_LIABILITY)
        if cod_batch_ok.get(r.remittance_ref, False):
            buckets["received"] += eff
        else:
            buckets["exc_cod_batch"] += eff
            if r.remittance_ref not in reported_cod_batches:
                reported_cod_batches.add(r.remittance_ref)
                got = bank_by_ref.get(r.remittance_ref)
                if got is None:
                    c.add("COD_BATCH_NOT_IN_BANK", "", r.remittance_ref, cod_batch_total[r.remittance_ref],
                          f"{r.courier} remittance {r.remittance_ref} ({inr(cod_batch_total[r.remittance_ref])}) "
                          f"has no matching credit in the bank statement.", IMPACT_SHORTFALL)
                else:
                    c.add("COD_BATCH_BANK_MISMATCH", "", r.remittance_ref,
                          abs(cod_batch_total[r.remittance_ref] - got),
                          f"{r.courier} remittance {r.remittance_ref} says {inr(cod_batch_total[r.remittance_ref])} "
                          f"but the bank received {inr(got)}.", IMPACT_SHORTFALL)

    # ---- payments that don't belong to a November order -------------------------------------
    next_period = []
    for p in caps.itertuples():
        if p.known_order:
            continue
        if pd.notna(p.ts) and p.ts >= end.tz_convert("UTC"):
            next_period.append(p)
            continue
        if p.source == "settlement" and not p.order_id:
            c.add("UNIDENTIFIED_SETTLED_PAYMENT", "", p.payment_id, p.amount_p,
                  f"{p.payment_id} ({inr(p.amount_p)}) was paid out in a settlement but is missing from the "
                  f"gateway payment export and no webhook says which order it belongs to.", IMPACT_LIABILITY)
            continue
        c.add("UNKNOWN_ORDER_PAYMENT", p.order_id, p.payment_id, p.amount_p,
              f"{p.payment_id} captured {inr(p.amount_p)} for order '{p.order_id}' which does not exist in the "
              f"store - money received with no order.", IMPACT_LIABILITY)

    # ---- settlement batches vs bank -----------------------------------------------------------
    for b in batches.itertuples():
        if b.bank_status == "missing":
            c.add("SETTLEMENT_NOT_IN_BANK", "", b.settlement_id, b.net_p,
                  f"{b.gateway.title()} settlement {b.settlement_id} ({inr(b.net_p)}, UTR {b.utr}, {b.settled_on}) "
                  f"never reached the bank statement.", IMPACT_SHORTFALL)
        elif b.bank_status == "short":
            c.add("SETTLEMENT_SHORT_CREDIT", "", b.settlement_id, b.diff_p,
                  f"{b.gateway.title()} settlement {b.settlement_id} should have paid {inr(b.net_p)} but the bank "
                  f"received {inr(int(b.bank_p))} - short by {inr(b.diff_p)}.", IMPACT_SHORTFALL)
            buckets["received"] -= b.diff_p
            buckets["exc_batch_short"] += b.diff_p

    # unexplained bank credits from gateways / couriers
    known_utr = set(batches.utr)
    for r in bank[bank.credit_p.notna() & bank["mode"].isin(["NEFT", "IMPS"])].itertuples():
        up = r.narration.upper()
        if r.mode == "NEFT" and any(w in up for w in GATEWAY_BANK_WORDS) and r.ref not in known_utr:
            c.add("UNEXPLAINED_BANK_CREDIT", "", r.ref, r.credit_p,
                  f"Bank credit of {inr(r.credit_p)} on {r.date} ({r.narration}) matches no settlement file.",
                  IMPACT_LIABILITY)
        if r.mode == "IMPS" and r.ref not in cod_batch_total and "COD" in up:
            c.add("UNEXPLAINED_BANK_CREDIT", "", r.ref, r.credit_p,
                  f"Bank credit of {inr(r.credit_p)} on {r.date} ({r.narration}) matches no courier remittance file.",
                  IMPACT_LIABILITY)

    # ---- refunds ----------------------------------------------------------------------------
    ref_settled = {s.entity_id: s for s in ds.settlements[ds.settlements.kind == "refund"].itertuples()}
    for r in refunds.itertuples():
        age = (as_of - r.created_at.tz_convert(IST).date()).days
        if r.status == "failed":
            od = orders[orders.order_id == r.order_id]
            st = od.financial_status.iloc[0] if len(od) else ""
            if st in ("refunded", "partially_refunded"):
                c.add("REFUND_FAILED", r.order_id, r.refund_id, r.amount_p,
                      f"Refund {r.refund_id} of {inr(r.amount_p)} failed at {r.gateway}, but the store shows "
                      f"{r.order_id} as {st} - the customer has not been repaid.", IMPACT_LIABILITY)
            else:
                c.add("REFUND_FAILED", r.order_id, r.refund_id, r.amount_p,
                      f"Refund {r.refund_id} of {inr(r.amount_p)} failed at {r.gateway}.", IMPACT_LIABILITY)
        elif r.status == "processed":
            s = ref_settled.get(r.refund_id)
            if s is None and age > SETTLEMENT_SLA_DAYS + SETTLEMENT_GRACE_DAYS:
                c.add("REFUND_NOT_DEDUCTED", r.order_id, r.refund_id, r.amount_p,
                      f"Refund {r.refund_id} ({inr(r.amount_p)}) was processed but never appeared as a deduction "
                      f"in any {r.gateway} settlement.", IMPACT_LIABILITY)
            elif s is not None and -int(s.amount_p) != int(r.amount_p):
                c.add("REFUND_AMOUNT_MISMATCH", r.order_id, r.refund_id, abs(-int(s.amount_p) - int(r.amount_p)),
                      f"Refund {r.refund_id} is {inr(r.amount_p)} but the settlement deducted {inr(-int(s.amount_p))}.",
                      IMPACT_LIABILITY)
    # orders the store calls refunded but with no processed refund at all
    ok_refund_orders = {r.order_id for r in refunds.itertuples() if r.status == "processed"}
    failed_refund_orders = {r.order_id for r in refunds.itertuples() if r.status == "failed"}
    for o in orders[orders.financial_status.isin(["refunded", "partially_refunded"])].itertuples():
        if o.order_id not in ok_refund_orders and o.order_id not in failed_refund_orders:
            c.add("REFUND_MISSING", o.order_id, "", o.total_p,
                  f"Store shows {o.order_id} as {o.financial_status} but there is no refund record at the gateway.",
                  IMPACT_LIABILITY)

    # ---- chargebacks ------------------------------------------------------------------------
    adj = {a.entity_id: a for a in ds.settlements[ds.settlements.kind == "adjustment"].itertuples()}
    for d in ds.disputes.itertuples():
        if d.opened_on > as_of:
            continue  # raised after the data ends - nothing could be deducted yet
        a = adj.get(d.dispute_id)
        if d.status == "won":
            if a is not None:
                c.add("DISPUTE_WRONGLY_DEDUCTED", "", d.dispute_id, d.amount_p,
                      f"Dispute {d.dispute_id} was won but {inr(d.amount_p)} was still deducted from a settlement.",
                      IMPACT_SHORTFALL)
            continue
        if a is None:
            c.add("DISPUTE_NOT_DEDUCTED", "", d.dispute_id, d.amount_p,
                  f"{d.status.title()} dispute {d.dispute_id} ({inr(d.amount_p)}) should be deducted from "
                  f"settlements but no deduction found.", IMPACT_LOSS)
        elif INCLUDE_DISPUTES:
            kind = "CHARGEBACK_LOST" if d.status == "lost" else "CHARGEBACK_OPEN"
            c.add(kind, "", d.dispute_id, d.amount_p,
                  f"Customer dispute {d.dispute_id} ({d.reason.replace('_', ' ')}) on {d.payment_id} is {d.status}; "
                  f"{inr(d.amount_p)} was deducted from {d.gateway.title()} settlement.", IMPACT_LOSS)

    # ---- assemble ---------------------------------------------------------------------------
    ex = pd.DataFrame(c.rows, columns=["issue_type", "order_id", "payment_id", "amount_p", "explanation", "impact"])
    ex["amount"] = (ex.amount_p / 100).round(2)
    ex["prio_n"] = ex.apply(_priority, axis=1)
    ex = ex.sort_values(["prio_n", "amount_p"], ascending=[True, False], kind="stable").reset_index(drop=True)
    ex["priority"] = ex.prio_n.map({0: "HIGH", 1: "MEDIUM", 2: "LOW"})
    ex = ex.drop(columns="prio_n")

    resolved = pd.DataFrame(c.resolved)
    expected = int(orders[orders.payment_method.isin(["prepaid", "cod"])].total_p.sum())
    shortfall = sum(v for k, v in buckets.items() if k.startswith("exc_"))
    tie = dict(
        expected_p=expected,
        received_p=buckets["received"],
        in_transit_p=buckets["in_transit"],
        shortfall_p=shortfall,
        breakdown_p={k: v for k, v in sorted(buckets.items())},
        ties=(expected == buckets["received"] + buckets["in_transit"] + shortfall),
        next_period_payments=len(next_period),
        next_period_p=sum(int(p.amount_p) for p in next_period),
    )
    bank_tie = _bank_tieout(ds, batches, cod_batch_total, bank_by_ref)
    meta = dict(as_of=str(as_of), period_start=str(start.date()), period_end=str(end.date()),
                orders=len(orders), payments=len(pay), supplemented=int((pay.source != "export").sum()))
    return Result(exceptions=ex, resolved=resolved, tieout=tie, bank_tieout=bank_tie, meta=meta,
                  orders=orders, batches=batches)


def _priority(r) -> int:
    """0 = HIGH, 1 = MEDIUM, 2 = LOW. Bigger money and 'money is missing' rank first."""
    if r.issue_type in ("SETTLEMENT_NOT_IN_BANK", "UNEXPLAINED_BANK_CREDIT", "COD_BATCH_NOT_IN_BANK") \
            or r.amount_p >= 500000:
        return 0
    if r.amount_p >= 100000 or r.impact == IMPACT_SHORTFALL:
        return 1
    return 2


def _bank_tieout(ds, batches, cod_batch_total, bank_by_ref) -> dict:
    """Gateway cash waterfall: gross captured - fees - GST - refunds - disputes = bank credits (+ gaps)."""
    gross = int(batches.gross_p.sum()); fee = int(batches.fee_p.sum()); tax = int(batches.tax_p.sum())
    refunds = int(batches.refund_p.sum()); adjust = int(batches.adj_p.sum())
    net = int(batches.net_p.sum())
    credited = int(batches.loc[batches.bank_status.isin(["confirmed", "short"]), "bank_p"].sum())
    missing = int(batches.loc[batches.bank_status == "missing", "net_p"].sum())
    in_tr = int(batches.loc[batches.bank_status == "in_transit", "net_p"].sum())
    short = int(batches.loc[batches.bank_status == "short", "diff_p"].sum())
    cod_sent = int(sum(cod_batch_total.values()))
    cod_bank = int(sum(bank_by_ref.get(r, 0) for r in cod_batch_total))
    return dict(gross_p=gross, fees_p=fee, gst_p=tax, refunds_p=refunds, disputes_p=adjust, net_p=net,
                bank_credited_p=credited, missing_p=missing, in_transit_p=in_tr, short_p=short,
                ties=(gross - fee - tax + refunds + adjust == net and net == credited + missing + in_tr + short),
                cod_remitted_p=cod_sent, cod_in_bank_p=cod_bank)
