# Wavely — Playlist Analytics Lakehouse

Wavely is a local PySpark lakehouse that turns daily, nested playlist snapshots into validated analytical tables. It reconstructs additions and removals by comparing the same playlist on consecutive days. The project was built for Capstone C of the Creative Hub Data Engineering program using a synthetic music-platform dataset.

## Business questions and results

| Business question | Finding |
| --- | --- |
| Which tracks were added or removed most often? | The pipeline detected **1,911 changes** between September 1 and 7, 2026, with **1,274 additions** and **637 removals**. David Guetta’s *Silent Lights* led additions with 16 events. Ludovico Einaudi’s *Velvet Garden* led removals with 10. |
| How did playlist sizes change day by day? | The average grew on all six day-to-day comparisons, from **23.11 to 27.35 tracks**. The total across 150 complete playlists rose from 3,466 to 4,103 track memberships. |
| Which genres dominate public playlists, and what do collaborators add? | Pop (**30.7%**) and rock (**18.8%**) led the latest public snapshot, together accounting for 49.5% of 2,616 memberships. Pop also led both groups’ additions. Latin had the largest observed gap, at **13.9%** of collaborator additions and **10.4%** of owner additions. The groups contributed 115 and 1,159 additions, respectively. |

[Section 10 of the full-refresh notebook](notebooks/02_pipeline.ipynb) contains four Matplotlib charts covering track rankings, daily playlist sizes, public genres, and the contributor genre mix. Track and artist associations come from the synthetic dataset.

## Dataset

The source consists of seven JSONL files, one per day from September 1 to 7, 2026. Each line describes a playlist’s ID, name, visibility, owner and plan, along with track memberships containing the track ID, contributor ID, and addition timestamp. The reference CSVs contain 186 tracks, 20 artists, and 800 users.

| Validated metric | Count |
| --- | ---: |
| Playlists per day | 150 |
| Bronze and valid Silver playlist snapshots | 1,050 each |
| Valid Silver track memberships | 26,549 |
| Quarantined snapshots and tracks | 0 each |
| Snapshot count mismatches | 0 |

## Architecture

```mermaid
flowchart TD
    J["Daily JSONL snapshots"] --> B["Bronze · nested Parquet"]
    B --> S["Silver validation and reconciliation"]
    R["Reference CSVs"] --> S
    S --> Q["Quarantine · rejected records"]
    S --> P["Silver · validated snapshots and tracks"]
    P --> G["Gold · five analytical tables"]
    R --> G
    P --> D["Data quality checks"]
    G --> D
    G --> V["Section 10 · charts and insights"]
    D -->|Checks pass| M["state.json"]
```

| Layer | Responsibility |
| --- | --- |
| Bronze | Read nested JSONL with an explicit schema and retain the source file and ingestion timestamp. |
| Silver | Parse dates, flatten track arrays, validate required fields and reference IDs, and reconcile source and validated track counts. `playlist_snapshots` has one row per date and playlist. `playlist_tracks` adds track ID to that key. |
| Quarantine | Store rejected snapshots and track memberships separately, with reasons such as duplicate keys, invalid fields, unknown IDs, or a missing valid parent snapshot. |
| Gold | Detect track changes and build aggregates for playlist size, track rankings, and genre analysis. |

Change detection compares complete snapshots of the same playlist on consecutive calendar dates. Complete snapshots have equal source and validated track counts. Spark left-anti joins produce additions from tracks present only on the later day and removals from tracks present only on the earlier day. Both event types are dated on the later day. The first observation of a playlist establishes its baseline.

### Gold tables

| Table | Scope | Rows |
| --- | --- | ---: |
| `track_changes` | One detected addition or removal per date, playlist, and track | 1,911 |
| `daily_playlist_sizes` | Daily playlist count and total, average, minimum, and maximum track counts | 7 |
| `track_change_summary` | Counts by track and change type, enriched with track, artist, and genre metadata | 363 |
| `public_genres` | Track membership counts and shares by genre in complete public playlists on the latest snapshot date | 6 |
| `contributor_genres` | Detected additions across all playlists by genre and role, with shares calculated within each role | 12 |

## Data quality and idempotency

In-memory Silver tests cover malformed fields, unknown reference IDs, duplicate keys, empty playlists, and orphan track records. Five checks passed on persisted data in both modes. They cover uniqueness of snapshot, track membership, and change keys, snapshot completeness, and daily reconciliation with `today_size = yesterday_size + additions - removals`.

The full-refresh `run_pipeline()` overwrites the Parquet outputs in `lake/` and raises an error if a check fails. Its idempotency test returned **1,911 changes** on each of two runs. This is a count-level check. Ingestion timestamps can change between runs.

## Incremental processing

Notebook 03 follows Session 9. `load_state()` reads a JSON list of processed filenames from `lake_incremental/state.json`. `find_new_files(processed)` selects unseen daily JSONL files. If there are none, the pipeline returns without writing anything.

Each file has its own date folder in Bronze, Silver and Quarantine, for example `lake_incremental/silver/playlist_tracks/2026-09-04/`. Retrying a batch overwrites those dates and preserves earlier batches. Gold is rebuilt once per batch from the complete Silver history. A late September 4 file fills in both September 3–4 and September 4–5 comparisons. The pipeline never compares September 3 directly with September 5.

Only after all five checks pass does `save_state()` record the filenames. The final cell runs the pipeline again and checks that the filenames and change count stay the same. With the supplied seven files, expect **1,911 changes**.

In a separate test, September 4 arrived after September 7. Reprocessing September 4 restored both adjacent comparisons and preserved the earlier Bronze, Silver and Quarantine files. All five Gold tables matched the full refresh in both arrival orders. The comparison checked duplicate rows in both directions with `exceptAll`, ignored `_ingested_at` and compared source filenames without their directory paths.

The local `advanced-incremental` branch preserves the original implementation with separate run directories and versioned Gold. Use separate output folders for the two implementations because their state formats differ.

## Repository structure

| Path | Contents |
| --- | --- |
| [`notebooks/01_exploration.ipynb`](notebooks/01_exploration.ipynb) | Source schemas, reference checks, and daily snapshot profiling |
| [`notebooks/02_pipeline.ipynb`](notebooks/02_pipeline.ipynb) | Full refresh, Silver tests, quality checks, idempotency, and charts |
| [`notebooks/03_incremental_pipeline.ipynb`](notebooks/03_incremental_pipeline.ipynb) | Filename tracking, daily processing, Gold rebuild and rerun check |
| [`notebooks/wavely_transforms.py`](notebooks/wavely_transforms.py) | Importable copies of the schema and transformation rules from 02, plus Gold and quality checks for 03 |
| `data/` | Local course dataset, excluded from Git |
| `lake/` and `lake_incremental/` | Full-refresh output and incremental output, both excluded from Git |

## Installation and execution

The project uses Python, Apache Spark through PySpark, local Parquet, JSONL and CSV inputs, Jupyter, and Matplotlib. The notebooks were validated with **Python 3.13.7**, **PySpark 3.5.9**, and **Java 17**. Spark interprets timestamps in UTC.

1. Install Python and Java 17. Make Java available on `PATH` or set `JAVA_HOME`. Clone the repository and install the notebook dependencies in your Python environment.

   ```sh
   git clone https://github.com/rinesaahmedi/capstone-c-wavely-lakehouse.git
   cd capstone-c-wavely-lakehouse
   python -m pip install "pyspark==3.5.9" "matplotlib==3.10.6" jupyterlab
   ```

   On Windows, place compatible `winutils.exe` and `hadoop.dll` in `%HADOOP_HOME%\bin`. The pipeline notebooks default to `%LOCALAPPDATA%\SparkTools\hadoop-3.3.4` when `HADOOP_HOME` is unset.

2. Obtain the course dataset separately and place it under `data/`.

   ```text
   data/
   ├── playlists/     # Seven daily JSONL files for 2026-09-01 through 2026-09-07
   └── reference/
       ├── artists.csv
       ├── tracks.csv
       └── users.csv
   ```

3. Start JupyterLab with `jupyter lab` from the repository root. Open a notebook from the table above and use **Restart Kernel and Run All**. Start with `01` for exploration, `02` for a full refresh, or `03` for incremental processing. The incremental notebook can run independently.

4. Add complete files named `playlist_snapshots_YYYY-MM-DD.jsonl` to `data/playlists/` and rerun `03`. Keep the state file and the daily folders together. To replay all dates from scratch, start with a fresh incremental output folder.

## Limitations and future improvements

- Daily snapshots capture net membership changes between complete consecutive exports. Intra-day actions and removal actors cannot be recovered from this dataset.
- Genre shares describe playlist memberships and detected additions. The role comparison is descriptive and uses unequal sample sizes.
- The incremental implementation assumes one writer, immutable input files, and stable reference CSVs. Corrected inputs or changed references require a fresh lake.
- Publication across tables is **not atomic**. A failure can leave some tables updated and others incomplete. Keep the input files available and rerun the batch before reading results. If the state file itself is damaged, rebuild from the original files in a fresh folder.
- Rebuilding all five Gold tables is practical for seven days. Its cost grows with the Silver history.
- Notebook 02 remains self-contained. Keep the rules in `wavely_transforms.py` in sync with it when changing transformations.

## Author

**Rinesa Ahmedi** — Creative Hub Data Engineering Capstone.
