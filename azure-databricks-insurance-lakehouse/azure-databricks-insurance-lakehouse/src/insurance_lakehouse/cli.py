"""Local command-line entry point — no Spark, no cloud account needed.

Examples:
    python -m insurance_lakehouse.cli generate --out data/sample --policies 500
    python -m insurance_lakehouse.cli run-local --input data/sample --out data/output

``run-local`` executes the same Bronze->Silver->Gold rules that the
Databricks job runs, on CSV files, and prints a DQ + KPI summary. It is a
learning/demo harness, not a replacement for the Spark pipeline at scale.
"""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

from . import kpis, quality, synthetic, transforms

ENTITIES = ("policies", "claims", "payments")


def _write_csv(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    # Quarantine rows carry a list field; serialise it for CSV.
    flat = [
        {k: (";".join(v) if isinstance(v, list) else v) for k, v in r.items()} for r in rows
    ]
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(flat[0].keys()))
        writer.writeheader()
        writer.writerows(flat)


def _read_csv(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    # CSV is untyped: restore numeric fields the DQ rules expect as numbers.
    for row in rows:
        for field in ("premium_gbp", "claim_amount_gbp", "amount_gbp"):
            if field in row and row[field] not in ("", None):
                try:
                    row[field] = float(row[field])
                except ValueError:
                    pass  # leave as-is; the DQ rule will quarantine it
    return rows


def cmd_generate(args: argparse.Namespace) -> int:
    data = synthetic.generate(n_policies=args.policies, seed=args.seed)
    out = Path(args.out)
    for entity in ENTITIES:
        _write_csv(data[entity], out / f"{entity}.csv")
        print(f"{entity}: {len(data[entity])} rows -> {out / (entity + '.csv')}")
    return 0


def cmd_run_local(args: argparse.Namespace) -> int:
    bronze = {e: _read_csv(Path(args.input) / f"{e}.csv") for e in ENTITIES}
    silver = transforms.bronze_to_silver(bronze)
    gold = kpis.product_month_kpis(silver["policies"], silver["claims"], silver["payments"])
    out = Path(args.out)
    for name, rows in silver.items():
        _write_csv(rows, out / f"{name}.csv")
    _write_csv(gold, out / "gold_product_month_kpis.csv")
    (out / "summary.json").parent.mkdir(parents=True, exist_ok=True)
    summary = {
        "silver_rows": {e: len(silver[e]) for e in ENTITIES},
        "quarantine_rows": {e: len(silver[f"quarantine_{e}"]) for e in ENTITIES},
        "quarantine_by_rule": quality.dq_summary(
            silver["quarantine_policies"]
            + silver["quarantine_claims"]
            + silver["quarantine_payments"]
        ),
        "gold_rows": len(gold),
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="insurance-lakehouse")
    sub = parser.add_subparsers(dest="command", required=True)

    gen = sub.add_parser("generate", help="Generate synthetic Bronze CSVs")
    gen.add_argument("--out", default="data/sample")
    gen.add_argument("--policies", type=int, default=500)
    gen.add_argument("--seed", type=int, default=42)
    gen.set_defaults(func=cmd_generate)

    run = sub.add_parser("run-local", help="Run Bronze->Silver->Gold locally on CSVs")
    run.add_argument("--input", default="data/sample")
    run.add_argument("--out", default="data/output")
    run.set_defaults(func=cmd_run_local)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
