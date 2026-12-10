"""Challenge 4 · The full pipeline, with one command.

Run:  python -m challenges.challenge4_pipeline
"""
from __future__ import annotations

from datetime import datetime

import polars as pl

from challenges.challenge2_ingest import ingest
from challenges.challenge3_clean import clean, monthly_churn  # noqa: F401
from challenges.challenge5_quality import check  # noqa: F401
from lib.connection import read_parquet, upload_parquet, upload_text  # noqa: F401


def main(until: str | None = None) -> pl.DataFrame:
    """ingest -> clean -> check -> metric -> report.

    `until` ('YYYY-MM-DD') ignores the events from that date on: use it to process the history again.
    It must write to the bucket `clean`: events.parquet and monthly_churn.parquet,
    and write report.md in this folder with the monthly churn table.
    Returns the churn table.
    """
    ingest()
    events = read_parquet("raw", "events.parquet")
    users = read_parquet("raw", "users.parquet")
    if until:
        limit = pl.lit(datetime.fromisoformat(until)).dt.replace_time_zone("UTC")
        events = events.filter(pl.col("ts") < limit)
    # TODO: clean -> check -> monthly_churn -> save to `clean` (create it) -> report.md
    clean_events = clean(events, users)
    check(clean_events)
    churn = monthly_churn(clean_events, users)

    # Guardar en el bucket "clean" (crearlo si no existe)
    from lib.connection import s3
    if "clean" not in [b["Name"] for b in s3().list_buckets()["Buckets"]]:
        s3().create_bucket(Bucket="clean")
    upload_parquet(clean_events, "clean", "events.parquet")
    upload_parquet(churn, "clean", "monthly_churn.parquet")

    # Escribir report.md junto a este archivo
    from pathlib import Path
    lines = ["# Monthly churn", "", "| month | base | churned | rate |", "|---|---|---|---|"]
    for r in churn.iter_rows(named=True):
        lines.append(f"| {r['month']} | {r['base']} | {r['churned']} | {r['rate']:.2%} |")
    Path("report.md").write_text("\n".join(lines) + "\n")
    return churn


if __name__ == "__main__":
    print(main())
