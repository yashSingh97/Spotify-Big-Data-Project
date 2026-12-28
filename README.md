# Spotify Big Data Pipeline

Which genres reach the most markets? How often do artists work together? How has release volume changed over time?

This project turns Spotify catalog metadata into six analytical Parquet tables using PySpark. It runs as three Spark jobs, either from the command line or through Apache Airflow.

```mermaid
flowchart LR
    A[7 Parquet inputs] --> B[Bronze<br/>Partition by fetch date]
    B --> C[Silver<br/>Clean and join metadata]
    C --> D[Gold<br/>Aggregate metrics]
    D --> E[Tracks and artists]
    D --> F[Genres and markets]
    D --> G[Collaborations and trends]
```

## Source data

The [source inventory](docs/inventory.csv) lists **256 million track rows**, **58.6 million album rows** and **15.4 million artist rows**. These are source counts, before cleaning. The repository includes metadata only. Supply your own Parquet files under a single input directory.

| Files | Role |
| --- | --- |
| `tracks.parquet`, `albums.parquet`, `artists.parquet` | Catalog entities with numeric row IDs and millisecond fetch timestamps |
| `track_artists.parquet`, `artist_albums.parquet` | Artist credits and album associations |
| `artist_genres.parquet`, `available_markets.parquet` | Genre labels and comma-separated market codes |

The two image datasets in the inventory are unused. All seven inputs should come from the same snapshot so their row IDs align.

## Pipeline

1. [Bronze](jobs/bronze.py) adds ingestion timestamps and partitions the three entity tables by collection period. Missing timestamps go into batch 0. Reference tables are stored intact.
2. [Silver](jobs/silver.py) reads every partition, deduplicates entities by row ID, normalizes dates and genres, and expands artist credits and market lists. It produces ten tables.
3. [Gold](jobs/gold.py) combines those tables into the following outputs under `gold/`.

| Table | One row per | Measures |
| --- | --- | --- |
| `track_performance` | Track | Popularity, duration, artist count, market count and age |
| `artist_performance` | Artist | Followers, track and album counts, genres and collaborations |
| `genre_intelligence` | Genre | Distinct tracks, mean popularity and market coverage |
| `collaboration_network_summary` | Artist | Unique collaborators and shared credits |
| `track_success_features` | Track | Track and artist attributes for modeling, with popularity as a potential target |
| `release_trends` | Release year | Album and track counts |

## Run a refresh

Use a Spark 3.5 environment with Python 3.10 or 3.11, Java 17 and access to the source and output filesystems. The jobs use PySpark supplied by Spark. Airflow is optional.

**Each run overwrites the destination tables.** Choose a dedicated lake directory separate from the inputs. Wait for Gold to finish before querying a refreshed snapshot. Writes are independent across tables.

From the repository root on a Spark host, adjust these example HDFS locations to match your cluster.

```bash
export SPOTIFY_HOME="$PWD"
export SPOTIFY_SOURCE="hdfs:///datasets/spotify"
export SPOTIFY_LAKE="hdfs:///warehouse/spotify"

spark-submit jobs/bronze.py --source "$SPOTIFY_SOURCE" --lake "$SPOTIFY_LAKE"
spark-submit jobs/silver.py --lake "$SPOTIFY_LAKE"
spark-submit jobs/gold.py --lake "$SPOTIFY_LAKE"
```

For orchestration, deploy [spotify_catalog.py](dags/spotify_catalog.py) to the DAG directory of an Airflow 2.6–2.10 installation. Set the same three variables on the workers, make the repository accessible at `SPOTIFY_HOME`, and put `spark-submit` on their PATH. Trigger `spotify_catalog` manually. The DAG allows one active run and retries failed tasks once.

## Example analysis

Which widely represented genres have the highest average track popularity? In Spark SQL, replace the path below if you changed the lake location.

```sql
SELECT genre, track_count, ROUND(avg_track_popularity, 2) AS popularity, market_spread
FROM parquet.`hdfs:///warehouse/spotify/gold/genre_intelligence`
WHERE track_count >= 10000
ORDER BY popularity DESC, genre
LIMIT 10
```

## Interpreting the metrics

- A track inherits genres from credited artists and counts once per genre. Market coverage measures availability, not listener activity.
- A track with three artists adds two shared credits to each artist. Pair generation grows quadratically with the number of credits on a track.
- Track age uses the album release date. Missing months and days default to January and the first day of the month, respectively. Albums with invalid dates or years before 1900 are excluded from release trends.
- Missing popularity and follower counts default to zero. The feature table supports exploration and contains no trained model.
