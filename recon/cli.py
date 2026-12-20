"""python -m recon.cli --data data --out output"""
import argparse
from pathlib import Path

from .engine import reconcile, inr
from .loaders import load_dataset


def run(data_dir, out_dir, as_of=None):
    ds = load_dataset(data_dir)
    res = reconcile(ds, as_of)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    res.exceptions_csv().to_csv(out / "exceptions.csv", index=False)
    res.exceptions.to_csv(out / "exceptions_detailed.csv", index=False)
    res.resolved.to_csv(out / "resolved_not_exceptions.csv", index=False)
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data")
    ap.add_argument("--out", default="output")
    a = ap.parse_args()
    res = run(a.data, a.out)
    t, b = res.tieout, res.bank_tieout
    print(f"As of {res.meta['as_of']} | period {res.meta['period_start']} -> {res.meta['period_end']}")
    print(f"Expected {inr(t['expected_p'])} = received {inr(t['received_p'])} + in transit {inr(t['in_transit_p'])}"
          f" + shortfall exceptions {inr(t['shortfall_p'])}  -> ties: {t['ties']}")
    print(f"Bank tie-out ties: {b['ties']}")
    print(res.exceptions.groupby("issue_type").agg(n=("amount_p", "size"), rupees=("amount", "sum")).to_string())


if __name__ == "__main__":
    main()
