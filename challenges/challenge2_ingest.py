"""Challenge 2 · Ingestion: from Postgres to the object storage, as Parquet.

Run:  python -m challenges.challenge2_ingest
"""
from lib.connection import buckets, query, s3, upload_parquet  # noqa: F401


def ingest() -> None:
    """Copy the tables `users` and `events` to Parquet in the bucket `raw`.

    It must write  raw/users.parquet  and  raw/events.parquet,
    with the same columns and rows as the source tables.
    """

    # 1 Crea el bucket "raw" en caso de que no exista

    existentes = [b["Name"] for b in s3().list_buckets()["Buckets"]]
    if "raw" not in existentes:
        s3().create_bucket(Bucket="raw")

    # Copiamos las tablas

    for tabla in ["users", "events"]:
        df = query(f"select * from {tabla}")
        upload_parquet(df, "raw", f"{tabla}.parquet")
        print(f"raw/{tabla}.parquet: {df.height} filas")


if __name__ == "__main__":
    ingest()
