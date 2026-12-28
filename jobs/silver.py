"""Build Spotify silver tables from the bronze layer."""

import argparse

from pyspark.sql import SparkSession, functions as F


def transform(spark, lake):
    bronze = f"{lake}/bronze"
    silver = f"{lake}/silver"

    artists = spark.read.parquet(f"{bronze}/artists")

    albums = spark.read.parquet(f"{bronze}/albums")

    tracks = spark.read.parquet(f"{bronze}/tracks")

    artist_genres = spark.read.parquet(f"{bronze}/artist_genres")

    track_artists = spark.read.parquet(f"{bronze}/track_artists")

    artist_albums = spark.read.parquet(f"{bronze}/artist_albums")

    available_markets = spark.read.parquet(f"{bronze}/available_markets")

    artists_clean = (
        artists
        .dropDuplicates(["rowid"])
        .withColumn("fetched_ts", F.to_timestamp(F.col("fetched_at") / 1000))
        .withColumn("followers_total", F.coalesce(F.col("followers_total"), F.lit(0)))
        .withColumn("popularity", F.coalesce(F.col("popularity"), F.lit(0)))
        .select(
            F.col("rowid").alias("artist_rowid"),
            F.col("id").alias("artist_id"),
            "name",
            "followers_total",
            "popularity",
            "fetched_ts"
        )
    )

    artists_clean = artists_clean.repartition(8)
    artists_clean.write.mode("overwrite").parquet(f"{silver}/artists_clean")

    albums_clean = (
        albums
        .dropDuplicates(["rowid"])
        .withColumn(
            "release_date_standardized",
            F.when(F.col("release_date_precision") == "year",
                 F.concat(F.col("release_date"), F.lit("-01-01")))
            .when(F.col("release_date_precision") == "month",
                 F.concat(F.col("release_date"), F.lit("-01")))
            .otherwise(F.col("release_date"))
        )
        .withColumn("release_date_parsed", F.to_date("release_date_standardized"))
        .filter(
            F.col("release_date_parsed").isNotNull() &
            (F.year("release_date_parsed") >= 1900)
        )
        .withColumn("release_year", F.year("release_date_parsed"))
        .withColumn("fetched_ts", F.to_timestamp(F.col("fetched_at") / 1000))
        .withColumn("popularity", F.coalesce(F.col("popularity"), F.lit(0)))
        .withColumn("total_tracks", F.coalesce(F.col("total_tracks"), F.lit(0)))
        .select(
            F.col("rowid").alias("album_rowid"),
            F.col("id").alias("album_id"),
            "name",
            "album_type",
            "popularity",
            "release_date_parsed",
            "release_year",
            "total_tracks",
            "available_markets_rowid",
            "fetched_ts"
        )
    )

    albums_clean = albums_clean.repartition(32)
    albums_clean.write.mode("overwrite").parquet(f"{silver}/albums_clean")

    tracks_clean = (
        tracks
        .dropDuplicates(["rowid"])
        .withColumn("fetched_ts", F.to_timestamp(F.col("fetched_at") / 1000))
        .withColumn("duration_seconds", F.col("duration_ms") / 1000)
        .withColumn(
            "duration_bucket",
            F.when(F.col("duration_seconds") < 120, "short")
            .when(F.col("duration_seconds") < 240, "medium")
            .otherwise("long")
        )
        .withColumn("explicit_flag", F.col("explicit").cast("boolean"))
        .withColumn("popularity", F.coalesce(F.col("popularity"), F.lit(0)))
        .select(
            F.col("rowid").alias("track_rowid"),
            F.col("id").alias("track_id"),
            "name",
            "album_rowid",
            "duration_ms",
            "duration_seconds",
            "duration_bucket",
            "explicit_flag",
            "popularity",
            "available_markets_rowid",
            "fetched_ts"
        )
    )

    tracks_clean = tracks_clean.repartition(128)
    tracks_clean.write.mode("overwrite").parquet(f"{silver}/tracks_clean")

    track_artist_expanded = (
        track_artists
        .dropDuplicates()
        .join(artists_clean, "artist_rowid", "left")
        .select(
            "track_rowid",
            "artist_rowid",
            "artist_id",
            F.col("popularity").alias("artist_popularity"),
            "followers_total"
        )
    )

    track_artist_expanded = track_artist_expanded.repartition(128)
    track_artist_expanded.write.mode("overwrite").parquet(f"{silver}/track_artist_expanded")

    artist_album_expanded = (
        artist_albums
        .dropDuplicates()
        .join(albums_clean, "album_rowid", "left")
        .select(
            "artist_rowid",
            "album_rowid",
            "release_year",
            F.col("popularity").alias("album_popularity")
        )
    )

    artist_album_expanded = artist_album_expanded.repartition(128)
    artist_album_expanded.write.mode("overwrite").parquet(f"{silver}/artist_album_expanded")

    artist_genre_expanded = (
        artist_genres
        .withColumn("genre", F.lower(F.trim(F.col("genre"))))
        .filter(F.col("genre") != "")
        .dropDuplicates()
    )
    artist_genre_expanded.write.mode("overwrite").parquet(f"{silver}/artist_genre_expanded")

    markets_exploded = (
        available_markets
        .withColumn("market_code", F.explode(F.split(F.col("available_markets"), ",")))
        .withColumn("market_code", F.trim(F.col("market_code")))
        .filter(F.col("market_code") != "")
        .select(
            F.col("rowid").alias("available_markets_rowid"),
            "market_code"
        )
    )

    tracks_for_markets = (
        tracks_clean
        .select("track_rowid", "available_markets_rowid")
    )

    market_expanded = (
        tracks_for_markets
        .join(markets_exploded, "available_markets_rowid", "left")
        .select("track_rowid", "market_code")
    )
    market_expanded.write.mode("overwrite").parquet(f"{silver}/market_expanded")

    track_artist_aggregates = (
        track_artist_expanded
        .groupBy("track_rowid")
        .agg(
            F.countDistinct("artist_rowid").alias("artist_count"),
            F.avg("artist_popularity").alias("avg_artist_popularity"),
            F.avg("followers_total").alias("avg_artist_followers")
        )
    )
    track_artist_aggregates.write.mode("overwrite").parquet(f"{silver}/track_artist_aggregates")

    album_track_aggregates = (
        tracks_clean
        .groupBy("album_rowid")
        .agg(
            F.count("*").alias("tracks_per_album"),
            F.avg("popularity").alias("avg_track_popularity"),
            F.sum("duration_seconds").alias("album_duration_total")
        )
    )
    album_track_aggregates.write.mode("overwrite").parquet(f"{silver}/album_track_aggregates")

    credits = track_artist_expanded.select("track_rowid", "artist_rowid").distinct()

    pairs = (
        credits.alias("a")
        .join(credits.alias("b"), "track_rowid")
        .filter(F.col("a.artist_rowid") != F.col("b.artist_rowid"))
        .select(
            F.col("a.artist_rowid").alias("artist_rowid"),
            F.col("b.artist_rowid").alias("collaborator"),
        )
    )

    artist_collaboration_metrics = (
        pairs
        .groupBy("artist_rowid")
        .agg(
            F.countDistinct("collaborator").alias("unique_collaborators"),
            F.count("*").alias("collaboration_count")
        )
    )
    artist_collaboration_metrics.write.mode("overwrite").parquet(f"{silver}/artist_collaboration_metrics")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Spotify silver").getOrCreate()
    try:
        transform(spark, args.lake)
    finally:
        spark.stop()
