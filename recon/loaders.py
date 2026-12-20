"""Loaders: read every raw file and normalise it.

Rules that apply everywhere downstream:
  * money is an integer number of PAISE (never floats)
  * every timestamp is timezone-aware; "date" comparisons use IST
  * IDs are strings (AWBs and Cashfree ids look like numbers but must not become floats)
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import timezone, timedelta
from decimal import Decimal
from pathlib import Path

import pandas as pd

IST = timezone(timedelta(hours=5, minutes=30))


def to_paise(value) -> int | None:
    """'1234.50' -> 123450 using exact decimal maths (no float rounding)."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    s = str(value).strip()
    if s == "" or s.lower() == "nan":
        return None
    return int((Decimal(s) * 100).to_integral_value())


def _read(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def _ts_iso(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True, format="ISO8601")


@dataclass
class Dataset:
    orders: pd.DataFrame
    payments: pd.DataFrame          # both gateways, one row per attempt (export rows only)
    settlements: pd.DataFrame       # both gateways, one row per item
    refunds: pd.DataFrame
    disputes: pd.DataFrame
    cod: pd.DataFrame
    bank: pd.DataFrame
    webhook_events: list = field(default_factory=list)  # unsigned/replayed file or verified DB rows


def load_orders(d: Path) -> pd.DataFrame:
    df = _read(d / "store_orders.csv")
    for col in ("subtotal", "discount", "shipping", "total"):
        df[col + "_p"] = df[col].map(to_paise)
    df["created_at"] = _ts_iso(df["created_at"])
    df["delivered_at"] = df["delivered_at"].replace("", pd.NA)
    df["delivered_at"] = pd.to_datetime(df["delivered_at"], utc=True, format="ISO8601")
    return df


def load_payments(d: Path) -> pd.DataFrame:
    rows = []
    rz = _read(d / "razorpay_payments.csv")
    for r in rz.itertuples(index=False):
        rows.append(dict(
            payment_id=r.id, gateway="razorpay", order_id=r.order_receipt,
            amount_p=int(r.amount), status="captured" if r.status == "captured" else "failed",
            method=r.method, fee_p=int(r.fee or 0), tax_p=int(r.tax or 0),
            ts=pd.Timestamp(int(r.created_at), unit="s", tz="UTC"), source="export"))
    cf = _read(d / "cashfree_payments.csv")
    for r in cf.itertuples(index=False):
        ts = pd.to_datetime(r.payment_time, format="%d-%m-%Y %H:%M:%S").tz_localize(IST).tz_convert("UTC")
        rows.append(dict(
            payment_id=r.cf_payment_id, gateway="cashfree", order_id=r.order_id,
            amount_p=to_paise(r.payment_amount), status="captured" if r.payment_status == "SUCCESS" else "failed",
            method=r.payment_group, fee_p=to_paise(r.service_charge) or 0, tax_p=to_paise(r.service_tax) or 0,
            ts=ts, source="export"))
    return pd.DataFrame(rows)


def load_settlements(d: Path) -> pd.DataFrame:
    rz = _read(d / "razorpay_settlements.csv")
    a = pd.DataFrame(dict(
        settlement_id=rz.settlement_id, gateway="razorpay",
        kind=rz.type.map({"payment": "payment", "refund": "refund", "adjustment": "adjustment"}),
        entity_id=rz.entity_id, amount_p=rz.amount.astype(int), fee_p=rz.fee.astype(int), tax_p=rz.tax.astype(int),
        settled_on=pd.to_datetime(rz.settled_on).dt.date, utr=rz.utr))
    cf = _read(d / "cashfree_settlements.csv")
    b = pd.DataFrame(dict(
        settlement_id=cf.settlement_id, gateway="cashfree",
        kind=cf.transfer_type.map({"PAYMENT": "payment", "REFUND": "refund", "ADJUSTMENT": "adjustment"}),
        entity_id=cf.reference_id, amount_p=cf.amount.map(to_paise), fee_p=cf.service_charge.map(to_paise),
        tax_p=cf.service_tax.map(to_paise),
        settled_on=pd.to_datetime(cf.settlement_date, format="%d/%m/%Y").dt.date, utr=cf.utr_no))
    df = pd.concat([a, b], ignore_index=True)
    df["net_p"] = df.amount_p - df.fee_p - df.tax_p
    return df


def load_refunds(d: Path) -> pd.DataFrame:
    df = _read(d / "refunds.csv")
    df["amount_p"] = df.amount.map(to_paise)
    df["created_at"] = _ts_iso(df.created_at)
    return df


def load_disputes(d: Path) -> pd.DataFrame:
    df = _read(d / "chargebacks.csv")
    df["amount_p"] = df.amount.map(to_paise)
    df["opened_on"] = pd.to_datetime(df.opened_at).dt.date
    return df


def load_cod(d: Path) -> pd.DataFrame:
    df = _read(d / "cod_remittances.csv")
    df["collected_p"] = df.cod_collected.map(to_paise)
    df["remitted_p"] = df.remitted_amount.map(to_paise)
    df["remitted_on"] = pd.to_datetime(df.remittance_date).dt.date
    return df


def load_bank(d: Path) -> pd.DataFrame:
    df = _read(d / "bank_statement.csv")
    df["date"] = pd.to_datetime(df["date"], format="%d-%b-%Y").dt.date
    df["credit_p"] = df.credit.map(to_paise)
    df["debit_p"] = df.debit.map(to_paise)
    parts = df.narration.str.extract(r"^(NEFT|IMPS|RTGS|ACH)/([^/]+)")
    df["mode"], df["ref"] = parts[0], parts[1]
    return df


def load_webhook_file(path: Path) -> list[dict]:
    """The replay file (unsigned). Used only to fill in payments missing from gateway exports."""
    if not path.exists():
        return []
    out = []
    for line in path.read_text().splitlines():
        if line.strip():
            e = json.loads(line)
            out.append(dict(
                type=e["event"], gateway=e["gateway"], payment_id=str(e["payment_id"]),
                order_id=e.get("order_id"), amount_p=to_paise(e.get("amount")),
                refund_id=e.get("refund_id"), at=pd.Timestamp(e["at"]).tz_convert("UTC")))
    return out


def load_dataset(data_dir: str | Path, webhook_events: list | None = None) -> Dataset:
    d = Path(data_dir)
    if webhook_events is None:
        webhook_events = load_webhook_file(d / "webhook_events.jsonl")
    return Dataset(
        orders=load_orders(d), payments=load_payments(d), settlements=load_settlements(d),
        refunds=load_refunds(d), disputes=load_disputes(d), cod=load_cod(d), bank=load_bank(d),
        webhook_events=webhook_events)
