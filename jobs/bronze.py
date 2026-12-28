"""Ingest a complete catalog snapshot and partition it by collection period."""

import argparse

from pyspark.sql import SparkSession, functions as F

ENTITIES = ("artists", "albums", "tracks")
LINKS = ("artist_albums", "artist_genres", "track_artists", "available_markets")


def ingest(spark, source, lake):
    # Preserve the original split boundaries while including unseen timestamps.
    batch = (
        F.when(F.col("fetched_at").isNull(), 0)
        .when(F.col("fetched_at") < 1745452800000, 1)
        .when(F.col("fetched_at") < 1755734400000, 2)
        .otherwise(3)
    )
    for table in ENTITIES + LINKS:
        frame = spark.read.parquet(f"{source}/{table}.parquet").withColumn(
            "ingestion_ts", F.current_timestamp()
        )
        if table in ENTITIES:
            frame = frame.withColumn("batch_id", batch)
            writer = frame.write.partitionBy("batch_id")
        else:
            writer = frame.write
        writer.mode("overwrite").parquet(f"{lake}/bronze/{table}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True)
    parser.add_argument("--lake", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Spotify Bronze").getOrCreate()
    try:
        ingest(spark, args.source, args.lake)
    finally:
        spark.stop()
