"""Skema dhe rregullat e 02_pipeline për përpunimin inkremental."""

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    BooleanType,
    ArrayType
)

SNAPSHOT_SCHEMA = StructType([
    StructField("snapshot_date", StringType()),

    StructField("playlist", StructType([
        StructField("id", StringType()),
        StructField("name", StringType()),
        StructField("is_public", BooleanType()),

        StructField("owner", StructType([
            StructField("user_id", StringType()),
            StructField("plan", StringType())
        ]))
    ])),

    StructField("tracks", ArrayType(
        StructType([
            StructField("track_id", StringType()),
            StructField("added_at", StringType()),
            StructField("added_by", StringType())
        ])
    ))
])


SNAPSHOT_KEY = ["snapshot_date", "playlist_id"]
KEY = [*SNAPSHOT_KEY, "track_id"]


def read_references(spark, reference):
    tracks = spark.read.csv(
        str(reference / "tracks.csv"),
        header=True,
        inferSchema=True
    )

    users = spark.read.csv(
        str(reference / "users.csv"),
        header=True,
        inferSchema=True
    )

    track_ref = tracks.select(
        F.col("track_id").alias("ref_track_id")
    ).distinct()

    owner_ref = users.select(
        F.col("user_id").alias("ref_owner_id")
    ).distinct()

    adder_ref = users.select(
        F.col("user_id").alias("ref_adder_id")
    ).distinct()

    return track_ref, owner_ref, adder_ref


def clean_playlist_snapshots(bronze, owner_ref):

    # Krijimi i tabelës së snapshots
    snapshots = bronze.select(
        F.col("snapshot_date").alias("raw_snapshot_date"),
        F.to_date("snapshot_date", "yyyy-MM-dd").alias("snapshot_date"),
        F.col("playlist.id").alias("playlist_id"),
        F.col("playlist.name").alias("playlist_name"),
        F.col("playlist.is_public").alias("is_public"),
        F.col("playlist.owner.user_id").alias("owner_id"),
        F.col("playlist.owner.plan").alias("owner_plan"),
        F.when(
            F.col("tracks").isNotNull(),
            F.size("tracks")
        ).alias("source_track_count"),
        "_source_file",
        "_ingested_at"
    )

    # Validimi i fushave të detyrueshme
    is_valid = (
        F.col("snapshot_date").isNotNull() &
        F.col("playlist_id").isNotNull() &
        F.col("owner_id").isNotNull() &
        F.col("is_public").isNotNull() &
        F.col("source_track_count").isNotNull() &
        F.col("_source_file").isNotNull() &
        F.col("_ingested_at").isNotNull() &
        (F.trim("playlist_id") != "") &
        (F.trim("owner_id") != "")
    )

    valid = snapshots.filter(is_valid)

    invalid = snapshots.filter(~is_valid)

    # Identifikimi i duplikateve
    duplicates = (
        valid
        .groupBy(*SNAPSHOT_KEY)
        .count()
        .filter(F.col("count") > 1)
    )

    duplicate_rows = valid.join(
        duplicates, SNAPSHOT_KEY, "left_semi"
    )

    unique = valid.join(
        duplicates, SNAPSHOT_KEY, "left_anti"
    )

    # Validimi i referencës së pronarit
    unknown_owners = unique.join(
        owner_ref,
        F.col("owner_id") == F.col("ref_owner_id"),
        "left_anti"
    )

    clean = unique.join(
        owner_ref,
        F.col("owner_id") == F.col("ref_owner_id"),
        "left_semi"
    ).drop("raw_snapshot_date")

    # Arsyet e refuzimit
    invalid = invalid.withColumn(
        "quarantine_reason",
        F.lit("Missing or invalid required field")
    )

    duplicate_rows = duplicate_rows.withColumn(
        "quarantine_reason",
        F.lit("Duplicate snapshot key")
    )

    unknown_owners = unknown_owners.withColumn(
        "quarantine_reason",
        F.lit("Unknown owner")
    )

    # Bashkimi i rekordeve të pavlefshme
    quarantine = (
        invalid
        .unionByName(duplicate_rows)
        .unionByName(unknown_owners)
    )

    return clean, quarantine


def clean_playlist_tracks(bronze, track_ref, owner_ref, adder_ref):

    # 1. Shpalosja e listës së këngëve
    flattened = bronze.select(
        "snapshot_date",
        F.col("playlist.id").alias("playlist_id"),
        F.col("playlist.name").alias("playlist_name"),
        F.col("playlist.is_public").alias("is_public"),
        F.col("playlist.owner.user_id").alias("owner_id"),
        F.col("playlist.owner.plan").alias("owner_plan"),
        F.explode("tracks").alias("track"),
        "_source_file",
        "_ingested_at"
    ).select(
        "snapshot_date",
        "playlist_id",
        "playlist_name",
        "is_public",
        "owner_id",
        "owner_plan",
        "track.*",
        "_source_file",
        "_ingested_at"
    )

    # 2. Konvertimi i tipeve
    typed = (
        flattened
        .withColumn("raw_snapshot_date", F.col("snapshot_date"))
        .withColumn("raw_added_at", F.col("added_at"))
        .withColumn(
            "snapshot_date",
            F.to_date("snapshot_date", "yyyy-MM-dd")
        )
        .withColumn(
            "added_at",
            F.to_timestamp("added_at", "yyyy-MM-dd'T'HH:mm:ss")
        )
    )

    # 3. Fushat e detyrueshme dhe rendi kohor
    is_valid = (
        F.col("snapshot_date").isNotNull() &
        F.col("playlist_id").isNotNull() &
        F.col("track_id").isNotNull() &
        F.col("owner_id").isNotNull() &
        F.col("added_by").isNotNull() &
        F.col("added_at").isNotNull() &
        F.col("is_public").isNotNull() &
        F.col("_source_file").isNotNull() &
        F.col("_ingested_at").isNotNull() &
        (F.to_date("added_at") <= F.col("snapshot_date")) &
        (F.trim("playlist_id") != "") &
        (F.trim("track_id") != "") &
        (F.trim("owner_id") != "") &
        (F.trim("added_by") != "")
    )

    valid = typed.filter(is_valid)
    invalid = typed.filter(~is_valid)

    # 4. Rekordet e dyfishta
    duplicates = (
        valid
        .groupBy(*KEY)
        .count()
        .filter(F.col("count") > 1)
    )

    duplicate_rows = valid.join(
        duplicates, KEY, "left_semi"
    )

    unique_rows = valid.join(
        duplicates, KEY, "left_anti"
    )

    # 5. Integriteti referencial
    checked = (
        unique_rows
        .join(
            track_ref,
            F.col("track_id") == F.col("ref_track_id"),
            "left"
        )
        .join(
            owner_ref,
            F.col("owner_id") == F.col("ref_owner_id"),
            "left"
        )
        .join(
            adder_ref,
            F.col("added_by") == F.col("ref_adder_id"),
            "left"
        )
    )

    # 6. Identifikimi i arsyeve
    checked = checked.withColumn(
        "quarantine_reason",
        F.concat_ws(
            ", ",
            F.when(
                F.col("ref_track_id").isNull(), "Unknown track"
            ),
            F.when(
                F.col("ref_owner_id").isNull(), "Unknown owner"
            ),
            F.when(
                F.col("ref_adder_id").isNull(), "Unknown adder"
            )
        )
    )

    # 7. Ndarja e rekordeve valide dhe invalide
    clean = (
        checked
        .filter(F.col("quarantine_reason") == "")
        .drop(
            "ref_track_id",
            "ref_owner_id",
            "ref_adder_id",
            "quarantine_reason"
        )
    )

    invalid_references = (
        checked
        .filter(F.col("quarantine_reason") != "")
        .drop(
            "ref_track_id",
            "ref_owner_id",
            "ref_adder_id"
        )
    )

    # 8. Bashkimi i rekordeve në karantinë
    invalid = invalid.withColumn(
        "quarantine_reason",
        F.lit("Missing required field or invalid date")
    )

    duplicate_rows = duplicate_rows.withColumn(
        "quarantine_reason",
        F.lit("Duplicate composite key")
    )

    quarantine = (
        invalid
        .unionByName(duplicate_rows)
        .unionByName(invalid_references)
    )

    return clean, quarantine


def reconcile_playlist_tables(silver_snapshots, silver, quarantine):
    # Kalimi në karantinë i këngëve pa një gjendje të vlefshme të listës
    orphan_tracks = silver.join(
        silver_snapshots, SNAPSHOT_KEY, "left_anti"
    ).withColumn(
        "quarantine_reason",
        F.lit("Missing valid playlist snapshot")
    )

    quarantine = quarantine.unionByName(orphan_tracks)

    silver = silver.join(
        silver_snapshots, SNAPSHOT_KEY, "left_semi"
    ).drop("raw_snapshot_date", "raw_added_at")

    # Krahasimi i numrit të këngëve me atë të burimit
    valid_track_counts = (
        silver
        .groupBy(*SNAPSHOT_KEY)
        .agg(F.count("*").alias("valid_track_count"))
    )

    snapshot_counts = (
        silver_snapshots
        .join(valid_track_counts, SNAPSHOT_KEY, "left")
        .fillna(0, subset=["valid_track_count"])
        .withColumn(
            "track_count_difference",
            F.col("source_track_count") -
            F.col("valid_track_count")
        )
    )

    return silver, snapshot_counts, quarantine


def detect_track_changes(silver_tracks, complete_snapshots):

    previous_snapshots = complete_snapshots.select(
        F.date_add("snapshot_date", 1).alias("snapshot_date"),
        "playlist_id"
    )

    comparison_pairs = complete_snapshots.select(
        *SNAPSHOT_KEY
    ).join(
        previous_snapshots,
        SNAPSHOT_KEY,
        "inner"
    )

    today_tracks = silver_tracks.join(
        comparison_pairs,
        SNAPSHOT_KEY,
        "left_semi"
    )

    yesterday_tracks = silver_tracks.withColumn(
        "snapshot_date",
        F.date_add("snapshot_date", 1)
    ).join(
        comparison_pairs,
        SNAPSHOT_KEY,
        "left_semi"
    )

    added = today_tracks.join(
        yesterday_tracks, KEY, "left_anti"
    ).withColumn("change_type", F.lit("added"))

    removed = yesterday_tracks.join(
        today_tracks, KEY, "left_anti"
    ).withColumn("change_type", F.lit("removed"))

    return added.unionByName(removed)


def calculate_playlist_sizes(complete_snapshots):

    return complete_snapshots.groupBy("snapshot_date").agg(
        F.count("*").alias("total_playlists"),
        F.sum("valid_track_count").alias("total_tracks"),
        F.round(
            F.avg("valid_track_count"), 2
        ).alias("avg_playlist_size"),
        F.min("valid_track_count").alias("min_playlist_size"),
        F.max("valid_track_count").alias("max_playlist_size")
    )


def summarize_track_changes(track_changes, tracks, artists):

    return (
        track_changes
        .groupBy("track_id", "change_type")
        .agg(F.count("*").alias("change_count"))
        .join(
            tracks.select("track_id", "title", "artist_id", "genre"),
            "track_id",
            "left"
        )
        .join(
            artists.select("artist_id", "artist_name"),
            "artist_id",
            "left"
        )
    )


def analyze_public_genres(
    silver_tracks, complete_snapshots, tracks, latest_date
):

    public_tracks = (
        silver_tracks
        .join(
            complete_snapshots.select(*SNAPSHOT_KEY),
            SNAPSHOT_KEY,
            "left_semi"
        )
        .filter(
            (F.col("snapshot_date") == latest_date) &
            (F.col("is_public") == True)
        )
    )

    public_genres = (
        public_tracks
        .join(
            tracks.select("track_id", "genre"),
            "track_id",
            "left"
        )
        .groupBy("genre")
        .agg(F.count("*").alias("track_count"))
    )

    total_public_tracks = public_tracks.count()

    if total_public_tracks == 0:
        return public_genres.withColumn(
            "genre_percentage",
            F.lit(None).cast("double")
        )

    return public_genres.withColumn(
        "genre_percentage",
        F.round(
            F.col("track_count") / total_public_tracks * 100,
            2
        )
    )


def analyze_contributors(track_changes, tracks):

    contributor_tracks = (
        track_changes
        .filter(F.col("change_type") == "added")
        .withColumn(
            "contributor_type",
            F.when(
                F.col("owner_id") == F.col("added_by"),
                "owner"
            ).otherwise("collaborator")
        )
    )

    contributor_genres = (
        contributor_tracks
        .join(
            tracks.select("track_id", "genre"),
            "track_id",
            "left"
        )
        .groupBy("contributor_type", "genre")
        .agg(F.count("*").alias("track_count"))
    )

    contributor_totals = (
        contributor_genres
        .groupBy("contributor_type")
        .agg(F.sum("track_count").alias("total_tracks"))
    )

    return (
        contributor_genres
        .join(
            contributor_totals,
            "contributor_type",
            "left"
        )
        .withColumn(
            "genre_percentage",
            F.round(
                F.col("track_count") / F.col("total_tracks") * 100,
                0
            )
        )
    )


def check(name, bad_rows):

    count = bad_rows.count()

    if count == 0:
        print(f"PASS: {name}")
    else:
        print(f"FAIL: {name} ({count} invalid records)")

    return count == 0


def reconcile_daily_changes(complete_snapshots, track_changes):

    # Madhesia e sotme
    today_sizes = complete_snapshots.select(
        *SNAPSHOT_KEY,
        F.col("valid_track_count").alias("today_size")
    )

    # Madhesia e djeshme
    yesterday_sizes = complete_snapshots.select(
        F.date_add("snapshot_date", 1).alias("snapshot_date"),
        "playlist_id",
        F.col("valid_track_count").alias("yesterday_size")
    )

    # Numerimi i ndryshimeve
    daily_changes = track_changes.groupBy(*SNAPSHOT_KEY).agg(
        F.sum(
            F.when(F.col("change_type") == "added", 1).otherwise(0)
        ).alias("added_count"),
        F.sum(
            F.when(F.col("change_type") == "removed", 1).otherwise(0)
        ).alias("removed_count")
    )

    # Bashkimi dhe llogaritja e madhesise se pritshme
    reconciliation = (
        today_sizes
        .join(yesterday_sizes, SNAPSHOT_KEY, "inner")
        .join(daily_changes, SNAPSHOT_KEY, "left")
        .fillna(0, subset=["added_count", "removed_count"])
        .withColumn(
            "expected_size",
            F.col("yesterday_size") +
            F.col("added_count") -
            F.col("removed_count")
        )
    )

    return reconciliation


def rebuild_gold(spark, snapshots, tracks, reference_dir, gold):
    # Gold rindërtohet nga i gjithë historiku Silver, duke përfshirë ditën e re.
    complete = snapshots.filter(F.col("track_count_difference") == 0)
    latest = snapshots.agg(F.max("snapshot_date")).first()[0]
    track_reference = spark.read.csv(str(reference_dir / "tracks.csv"), header=True, inferSchema=True)
    artists = spark.read.csv(str(reference_dir / "artists.csv"), header=True, inferSchema=True)
    for reference, key in ((track_reference, "track_id"), (artists, "artist_id")):
        if reference.groupBy(key).count().filter(F.col("count") > 1).take(1):
            raise ValueError(f"Duplicate reference key: {key}")

    changes_path = str(gold / "track_changes")
    detect_track_changes(tracks, complete).write.mode("overwrite").parquet(changes_path)
    changes = spark.read.parquet(changes_path)

    for name, frame in {
        "daily_playlist_sizes": calculate_playlist_sizes(complete),
        "track_change_summary": summarize_track_changes(changes, track_reference, artists),
        "public_genres": analyze_public_genres(tracks, complete, track_reference, latest),
        "contributor_genres": analyze_contributors(changes, track_reference),
    }.items():
        frame.write.mode("overwrite").parquet(str(gold / name))
    return changes


def run_checks(snapshots, tracks, changes):
    # Zbatohen të njëjtat pesë kontrolle mbi historikun dhe rezultatet e ruajtura.
    complete = snapshots.filter(F.col("track_count_difference") == 0)
    reconciled = reconcile_daily_changes(complete, changes)
    checks = {
        "Snapshot uniqueness": snapshots.groupBy(*SNAPSHOT_KEY).count().filter(F.col("count") > 1),
        "Track uniqueness": tracks.groupBy(*KEY).count().filter(F.col("count") > 1),
        "Snapshot completeness": snapshots.filter(F.col("track_count_difference") != 0),
        "Change uniqueness": changes.groupBy(*KEY).count().filter(F.col("count") > 1),
        "Daily reconciliation": reconciled.filter(F.col("today_size") != F.col("expected_size")),
    }
    results = [check(name, invalid) for name, invalid in checks.items()]
    if not all(results):
        raise ValueError("Data quality checks failed.")
