"""Build Spotify gold tables from the silver layer."""

import argparse

from pyspark.sql import SparkSession, functions as F


def transform(spark, lake):
    silver = f"{lake}/silver"
    gold = f"{lake}/gold"

    artists_clean = spark.read.parquet(f"{silver}/artists_clean")

    albums_clean = spark.read.parquet(f"{silver}/albums_clean")

    tracks_clean = spark.read.parquet(f"{silver}/tracks_clean")

    track_artist_expanded = spark.read.parquet(f"{silver}/track_artist_expanded")

    artist_album_expanded = spark.read.parquet(f"{silver}/artist_album_expanded")

    artist_genre_expanded = spark.read.parquet(f"{silver}/artist_genre_expanded")

    market_expanded = spark.read.parquet(f"{silver}/market_expanded")

    track_artist_aggregates = spark.read.parquet(f"{silver}/track_artist_aggregates")

    artist_collaboration_metrics = spark.read.parquet(f"{silver}/artist_collaboration_metrics")

    market_counts = (
        market_expanded
        .groupBy("track_rowid")
        .agg(F.countDistinct("market_code").alias("market_count"))
    )

    track_performance = (
        tracks_clean
        .join(
            albums_clean.select("album_rowid", "release_year", "release_date_parsed"),
            "album_rowid",
            "left"
        )
        .join(track_artist_aggregates, "track_rowid", "left")
        .join(market_counts, "track_rowid", "left")
        .withColumn(
            "track_age_days",
            F.datediff(F.current_date(), F.col("release_date_parsed"))
        )
        .fillna(0, subset=["market_count", "artist_count", "avg_artist_popularity", "avg_artist_followers"])
    )
    track_performance.write.mode("overwrite").parquet(f"{gold}/track_performance")

    artist_tracks = (
        track_artist_expanded
        .groupBy("artist_rowid")
        .agg(F.countDistinct("track_rowid").alias("total_tracks"))
    )

    artist_albums_agg = (
        artist_album_expanded
        .groupBy("artist_rowid")
        .agg(F.countDistinct("album_rowid").alias("total_albums"))
    )

    artist_genres_agg = (
        artist_genre_expanded
        .groupBy("artist_rowid")
        .agg(F.countDistinct("genre").alias("genre_count"))
    )

    artist_performance = (
        artists_clean
        .join(artist_tracks, "artist_rowid", "left")
        .join(artist_albums_agg, "artist_rowid", "left")
        .join(artist_genres_agg, "artist_rowid", "left")
        .join(artist_collaboration_metrics, "artist_rowid", "left")
        .fillna(0)
    )
    artist_performance.write.mode("overwrite").parquet(f"{gold}/artist_performance")

    genre_tracks = (
        track_artist_expanded
        .join(artist_genre_expanded, "artist_rowid")
        .select("genre", "track_rowid").distinct()
        .join(tracks_clean, "track_rowid")
        .groupBy("genre")
        .agg(
            F.countDistinct("track_rowid").alias("track_count"),
            F.avg("popularity").alias("avg_track_popularity")
        )
    )

    genre_markets = (
        track_artist_expanded
        .join(artist_genre_expanded, "artist_rowid")
        .select("genre", "track_rowid").distinct()
        .join(market_expanded, "track_rowid")
        .groupBy("genre")
        .agg(F.countDistinct("market_code").alias("market_spread"))
    )

    genre_intelligence = (
        genre_tracks
        .join(genre_markets, "genre", "left")
        .fillna(0)
        .coalesce(4)
    )
    genre_intelligence.write.mode("overwrite").parquet(f"{gold}/genre_intelligence")

    collaboration_network_summary = (
        artists_clean
        .join(artist_collaboration_metrics, "artist_rowid", "left")
        .fillna(0)
    )
    collaboration_network_summary.write.mode("overwrite").parquet(f"{gold}/collaboration_network_summary")

    track_success_features = (
        tracks_clean
        .join(track_artist_aggregates, "track_rowid", "left")
        .join(
            albums_clean.select("album_rowid", "release_year"),
            "album_rowid",
            "left"
        )
        .join(market_counts, "track_rowid", "left")
        .fillna(0)
    )
    track_success_features.write.mode("overwrite").parquet(f"{gold}/track_success_features")

    album_releases = (
        albums_clean
        .groupBy("release_year")
        .agg(F.countDistinct("album_rowid").alias("album_releases"))
    )

    track_releases = (
        tracks_clean
        .join(albums_clean.select("album_rowid", "release_year"), "album_rowid")
        .groupBy("release_year")
        .agg(F.countDistinct("track_rowid").alias("track_releases"))
    )

    release_trends = (
        album_releases
        .join(track_releases, "release_year", "left")
        .orderBy("release_year")
        .coalesce(2)
    )
    release_trends.write.mode("overwrite").parquet(f"{gold}/release_trends")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Spotify gold").getOrCreate()
    try:
        transform(spark, args.lake)
    finally:
        spark.stop()
