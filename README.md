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

Notebook 02 defines the source schema, Bronze ingestion, Silver and quarantine rules, five Gold calculations and quality checks. Notebook 03 loads those definitions and the Spark session with `%run -i`. It sets `RUN_FULL_REFRESH` to `False` while loading 02 so that the full refresh, tests and charts are skipped. It then restores the flag. Both notebooks can start from a fresh kernel.

Notebook 03 uses the filename tracking pattern from Session 9. `load_state()` reads a JSON list of processed filenames from `lake_incremental/state.json`. `find_new_files(processed)` selects unseen daily JSONL files. If there are none, the pipeline returns without writing anything.

Use one file per day named `playlist_snapshots_YYYY-MM-DD.jsonl` with a valid calendar date. Bronze, Silver and Quarantine store each day in a separate folder, for example `lake_incremental/silver/playlist_tracks/2026-09-04/`. Retrying a batch overwrites those dates and preserves earlier batches. Gold is rebuilt once per batch from the complete Silver history. A late September 4 file fills in both September 3–4 and September 4–5 comparisons. The pipeline never compares September 3 directly with September 5.

Session 9 saves filenames after writing Bronze. Here, `save_state()` records them only after all five quality checks pass. The final code cell runs the pipeline again and checks that the filenames and change count stay the same. With the supplied seven files, expect **1,911 changes**.

In a separate test, September 4 arrived after September 7. Processing September 4 restored both adjacent comparisons and preserved the earlier Bronze, Silver and Quarantine files. All five Gold tables matched the full refresh in both arrival orders. The comparison checked duplicate rows in both directions with `exceptAll`, ignored `_ingested_at` and compared source filenames without their directory paths.

The [`advanced-incremental` branch](https://github.com/rinesaahmedi/capstone-c-wavely-lakehouse/tree/advanced-incremental) preserves the original implementation with separate run directories and versioned Gold. Use separate output folders for the two implementations because their state formats differ.

## Repository structure

| Path | Contents |
| --- | --- |
| [`notebooks/01_exploration.ipynb`](notebooks/01_exploration.ipynb) | Source schemas, reference checks, and daily snapshot profiling |
| [`notebooks/02_pipeline.ipynb`](notebooks/02_pipeline.ipynb) | Full refresh, Silver tests, quality checks, idempotency, and charts |
| [`notebooks/03_incremental_pipeline.ipynb`](notebooks/03_incremental_pipeline.ipynb) | Filename tracking, daily processing, Gold rebuild and rerun check |
| [`requirements.txt`](requirements.txt) | Python packages for the notebook kernel |
| `data/` | Local course dataset, excluded from Git |
| `lake/` and `lake_incremental/` | Full-refresh output and incremental output, both excluded from Git |

## Installation and execution

### 1. Prepare Python and Java

Use 64-bit Python 3.13 and JDK 17. Set `JAVA_HOME` to the JDK directory and add its `bin` directory to `PATH`. Check `python --version` and `java -version` in a new terminal. The project uses local Spark with UTC timestamps. PySpark includes Spark.

On Windows, obtain matching Hadoop 3.3.4 Windows binaries from a trusted source. Set `HADOOP_HOME` to the directory containing `bin\winutils.exe` and `bin\hadoop.dll`. Add `%HADOOP_HOME%\bin` to `PATH` and restart the terminal or editor. Notebooks 02 and 03 check both files before starting Spark. Linux and macOS skip this step.

### 2. Create a clean notebook environment

```sh
git clone https://github.com/rinesaahmedi/capstone-c-wavely-lakehouse.git
cd capstone-c-wavely-lakehouse
python -m venv .venv
```

Activate the environment with `.venv\Scripts\Activate.ps1` in PowerShell, `.venv\Scripts\activate.bat` in Command Prompt or `source .venv/bin/activate` on Linux and macOS. On systems where Python 3.13 is named `python3.13`, use that command to create the environment.

```sh
python -m pip install -r requirements.txt
python -m pip check
python -m ipykernel install --sys-prefix --name wavely --display-name "Python (Wavely)"
```

The kernel uses PySpark for processing, Matplotlib and its inline backend for charts, and IPython with `ipykernel` for notebook execution. IPython needs `nbformat` to read notebook 02 through `%run -i`. Install all packages in the same environment. Pip resolves their dependencies.

### 3. Add the course data

Obtain the Wavely dataset separately. It is excluded from Git. Place all seven daily files for September 1–7, 2026 and the three reference files under the repository root.

```text
data/
├── playlists/
│   ├── playlist_snapshots_2026-09-01.jsonl
│   ├── ...
│   └── playlist_snapshots_2026-09-07.jsonl
└── reference/
    ├── artists.csv
    ├── tracks.csv
    └── users.csv
```

### 4. Run either pipeline

Open the repository in a Jupyter-compatible editor such as VS Code with the Python and Jupyter extensions. Select the `.venv` interpreter as the notebook kernel. For a browser interface, install and launch JupyterLab from the activated environment.

```sh
python -m pip install "jupyterlab>=4,<5"
python -m jupyter lab
```

Select **Python (Wavely)** in JupyterLab. Use **Restart Kernel and Run All** for each notebook. On Windows, start one Spark session at a time. Simultaneous launches can collide on a temporary launcher file. Keep both notebooks together in `notebooks/` and start the kernel from that folder or the repository root.

- `02_pipeline.ipynb` builds `lake/` from the source files, runs the validation and idempotency tests, and displays four charts.
- `03_incremental_pipeline.ipynb` creates `lake_incremental/` and its own `state.json`. It can run first, even when `lake/` does not exist. To process another day, add a complete `playlist_snapshots_YYYY-MM-DD.jsonl` file and rerun 03. Keep the state file and daily folders together.

With a fresh output directory and the supplied data, each pipeline should pass all five quality checks and report **1,911 track changes**. Rerunning 03 without adding files should print `No new files.` and preserve the count. Neither pipeline requires previously generated outputs or a project dependency cache.

## Limitations and future improvements

- Daily snapshots capture net membership changes between complete consecutive exports. Intra-day actions and removal actors cannot be recovered from this dataset.
- Genre shares describe playlist memberships and detected additions. The role comparison is descriptive and uses unequal sample sizes.
- The incremental implementation assumes one writer, immutable input files, and stable reference CSVs. The pipeline skips filenames already in state, even if their contents change. Rebuild in a fresh lake if a processed file or reference changes.
- Publication across tables is **not atomic**. A failure can leave some tables updated and others incomplete. Gold reads every daily Silver folder, including any left by a failed batch. Keep all pending input files available and rerun the batch before reading results. If the state file itself is damaged, rebuild from the original files in a fresh folder.
- Rebuilding all five Gold tables is practical for seven days. Its cost grows with the Silver history.

## Author

**Rinesa Ahmedi** — Creative Hub Data Engineering Capstone.
