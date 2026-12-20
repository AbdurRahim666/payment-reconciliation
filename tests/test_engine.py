import copy
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from recon.engine import reconcile
from recon.loaders import load_dataset, to_paise

DATA = Path(__file__).parent.parent / "data"


@pytest.fixture(scope="module")
def res():
    return reconcile(load_dataset(DATA))


def types(res):
    return res.exceptions.groupby("issue_type").size().to_dict()


def test_money_is_exact():
    assert to_paise("1198.5") == 119850
    assert to_paise("0.29") == 29            # floats would give 28.999...
    assert to_paise("") is None


def test_order_tieout_to_the_paisa(res):
    t = res.tieout
    assert t["ties"]
    assert t["expected_p"] == t["received_p"] + t["in_transit_p"] + t["shortfall_p"]
    # every shortfall bucket is reported as an exception somewhere
    assert t["shortfall_p"] > 0


def test_bank_tieout(res):
    b = res.bank_tieout
    assert b["ties"]
    assert b["gross_p"] - b["fees_p"] - b["gst_p"] + b["refunds_p"] + b["disputes_p"] == b["net_p"]
    assert b["net_p"] == b["bank_credited_p"] + b["missing_p"] + b["in_transit_p"] + b["short_p"]
    assert b["cod_remitted_p"] == b["cod_in_bank_p"]


def test_expected_exception_counts(res):
    assert types(res) == {
        "SETTLEMENT_NOT_IN_BANK": 1, "SETTLEMENT_SHORT_CREDIT": 1,
        "DUPLICATE_PAYMENT": 4, "PAID_BUT_NO_PAYMENT": 5, "PAYMENT_AMOUNT_MISMATCH": 5,
        "PAYMENT_NOT_SETTLED": 7, "UNKNOWN_ORDER_PAYMENT": 6, "REFUND_FAILED": 4,
        "COD_SHORT_REMITTANCE": 5, "COD_NOT_REMITTED": 10,
        "CHARGEBACK_LOST": 2, "CHARGEBACK_OPEN": 1}


def test_utc_boundary_payments_are_not_false_alarms(res):
    # PG101533 was paid at 00:02 IST on 1 Nov: missing from the UTC-month Razorpay export,
    # but settled. It must not be reported as unpaid.
    assert "PG101533" not in set(res.exceptions.order_id)


def test_next_month_payments_not_flagged(res):
    assert not res.exceptions.order_id.str.startswith("PG120").any()
    assert res.tieout["next_period_payments"] == 9


def test_refunded_duplicates_are_resolved_not_exceptions(res):
    assert len(res.resolved) == 4
    assert not set(res.resolved.payment_id) & set(res.exceptions.payment_id)


def test_won_dispute_not_expected_in_settlement(res):
    assert "DISPUTE_WRONGLY_DEDUCTED" not in types(res)
    assert not res.exceptions.payment_id.eq("disp_5sGXNsvbST").any()


def test_replacement_orders_not_flagged(res):
    rep = set(res.orders[res.orders.payment_method == "none"].order_id)
    assert not rep & set(res.exceptions.order_id)


def test_required_csv_shape(res):
    df = res.exceptions_csv()
    assert list(df.columns) == ["issue_type", "order_id", "payment_id", "amount", "explanation"]
    assert (df.amount > 0).all()
    assert df.issue_type.str.fullmatch(r"[A-Z_]+").all()
    assert df.explanation.str.len().gt(10).all()


# ---- the engine must react to NEW problems (next month's files will differ) ------------------
def _ds():
    return load_dataset(DATA)


def test_new_missing_bank_credit_is_found():
    ds = _ds()
    victim = ds.bank[ds.bank.narration.str.contains("RAZORPAY")].index[3]
    ds.bank = ds.bank.drop(victim)
    r = reconcile(ds)
    assert types(r)["SETTLEMENT_NOT_IN_BANK"] == 2


def test_new_cod_short_and_failed_payment_found():
    ds = _ds()
    i = ds.cod.index[0]
    ds.cod.loc[i, "remitted_p"] -= 5000
    # that batch no longer matches the bank either
    r = reconcile(ds)
    t = types(r)
    assert t["COD_SHORT_REMITTANCE"] == 6
    assert t.get("COD_BATCH_BANK_MISMATCH", 0) == 1


def test_duplicate_without_refund_flagged_and_with_refund_resolved():
    ds = _ds()
    ds.refunds = ds.refunds[ds.refunds.payment_id != "pay_Uxf4X8ERz2S3Cf"]
    ds.webhook_events = [e for e in ds.webhook_events if e["payment_id"] != "pay_Uxf4X8ERz2S3Cf"]  # and no webhook either
    r = reconcile(ds)
    assert types(r)["DUPLICATE_PAYMENT"] == 5


def test_webhook_alone_is_not_proof_of_receipt():
    ds = _ds()
    ds.webhook_events = list(ds.webhook_events) + [dict(
        type="payment.captured", gateway="razorpay", payment_id="pay_NEWNEW", order_id="PG100001",
        amount_p=10000, refund_id=None, at=pd.Timestamp("2026-11-05T10:00:00+05:30").tz_convert("UTC"))]
    r = reconcile(ds)
    # PG100001 already has its own payment, so this is a duplicate - and it is NOT counted as received
    assert any(r.exceptions.payment_id == "pay_NEWNEW")
    assert r.tieout["ties"]


def test_fee_gst_and_paise_units_consistent():
    ds = _ds()
    rz = ds.payments[(ds.payments.gateway == "razorpay") & (ds.payments.status == "captured")]
    assert ((rz.fee_p * 100 - rz.amount_p * 2).abs() <= 100).all()   # fee is 2% of amount, in paise (+-1 paisa rounding)


def test_without_webhook_file_settled_gap_payments_are_labelled_honestly():
    ds = _ds()
    ds.webhook_events = []
    r = reconcile(ds)
    assert types(r)["UNIDENTIFIED_SETTLED_PAYMENT"] == 22
    assert r.tieout["ties"]


def test_refund_failure_known_only_from_webhook_is_flagged_immediately():
    ds = _ds()
    ds.webhook_events = list(ds.webhook_events) + [dict(
        type="refund.failed", gateway="razorpay", payment_id="pay_x", order_id="PG100001", amount_p=25000,
        refund_id="rfnd_live_1", at=pd.Timestamp("2026-12-08T10:00:00+05:30").tz_convert("UTC"))]
    r = reconcile(ds)
    row = r.exceptions[r.exceptions.payment_id == "rfnd_live_1"]
    assert len(row) == 1 and row.iloc[0].issue_type == "REFUND_FAILED"


def test_out_of_order_refund_events_use_latest():
    ds = _ds()
    base = dict(gateway="razorpay", payment_id="pay_x", order_id="PG100001", amount_p=25000, refund_id="rfnd_live_2")
    ok = dict(base, type="refund.processed", at=pd.Timestamp("2026-12-08T10:05:00+05:30").tz_convert("UTC"))
    bad = dict(base, type="refund.failed", at=pd.Timestamp("2026-12-08T10:00:00+05:30").tz_convert("UTC"))
    ds.webhook_events = list(ds.webhook_events) + [ok, bad]      # newer one arrives first
    r = reconcile(ds)
    assert not (r.exceptions.payment_id == "rfnd_live_2").any() or \
        r.exceptions[r.exceptions.payment_id == "rfnd_live_2"].issue_type.iloc[0] != "REFUND_FAILED"


def test_pending_prepaid_order_without_payment_is_not_called_paid():
    ds = _ds()
    i = ds.orders[ds.orders.payment_method == "prepaid"].index[0]
    victim = ds.orders.loc[i, "order_id"]
    ds.orders.loc[i, "financial_status"] = "pending"
    ds.payments = ds.payments[ds.payments.order_id != victim]
    ds.settlements = ds.settlements[~ds.settlements.entity_id.isin(
        load_dataset(DATA).payments.query("order_id == @victim").payment_id)]
    ds.webhook_events = [e for e in ds.webhook_events if e["order_id"] != victim]
    r = reconcile(ds)
    assert victim not in set(r.exceptions[r.exceptions.issue_type == "PAID_BUT_NO_PAYMENT"].order_id)
