"""Challenge 3 · Data that you can trust, and one metric.

The two functions receive DataFrames with the same columns as the tables
(`events`: id, user_id, event_type, ts, payload; `users`: id, email, plan, signup_date).
Write your decisions in DEFINITION.md.
"""
import polars as pl

TEST_EMAIL = r"(\.test$|@reservia\.)"


def _real_users(users: pl.DataFrame) -> pl.DataFrame:
    return users.filter(~pl.col("email").str.to_lowercase().str.contains(TEST_EMAIL))


def clean(events: pl.DataFrame, users: pl.DataFrame) -> pl.DataFrame:
    """Return only the events that you can trust for the metric."""
    real_ids = _real_users(users)["id"]
    return (
        events
        .with_columns(pl.col("payload").cast(pl.Utf8).str.json_path_match("$.event_id").alias("_eid"))
        .sort("id")
        .unique(subset="_eid", keep="first", maintain_order=True)   # quitar duplicados
        .filter(pl.col("user_id").is_in(real_ids))                  # quitar usuarios de prueba
        .drop("_eid")
    )


def monthly_churn(events: pl.DataFrame, users: pl.DataFrame) -> pl.DataFrame:
    starts = (
        events.filter(pl.col("event_type") == "subscription_started")
        .group_by("user_id").agg(pl.col("ts").min().dt.date().alias("sub_start"))
    )
    real = (
        _real_users(users).select(pl.col("id").alias("user_id"), "signup_date")
        .join(starts, on="user_id", how="left")
        .select("user_id", pl.coalesce("sub_start", "signup_date").alias("start"))
    )
    cancels = (
        events.filter(pl.col("event_type") == "subscription_cancelled")
        .group_by("user_id").agg(pl.col("ts").min().dt.date().alias("cancel"))
    )
    subs = real.join(cancels, on="user_id", how="left")
    months = events.select(pl.col("ts").dt.truncate("1mo").dt.date().unique().sort())["ts"]

    rows = []
    for first in months:
        nxt = (pl.Series([first]).dt.offset_by("1mo"))[0]
        base = subs.filter((pl.col("start") < first) & (pl.col("cancel").is_null() | (pl.col("cancel") >= first)))
        churned = base.filter(pl.col("cancel").is_not_null() & (pl.col("cancel") < nxt)).height
        rows.append({"month": first.strftime("%Y-%m"), "base": base.height, "churned": churned,
                     "rate": churned / base.height if base.height else 0.0})
    return pl.DataFrame(rows, schema={"month": pl.Utf8, "base": pl.Int64, "churned": pl.Int64, "rate": pl.Float64})