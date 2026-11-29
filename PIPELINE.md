# Ingestion Pipeline

How raw NOAA GHCN-Daily observations get from the public S3 bucket into
Postgres (`raw.observations`). For the full project (dbt, Airflow, the ops
agent), see [README.md](README.md); for the reasoning, [DECISIONS.md](DECISIONS.md).

## Flow

    run_observations_pipeline(daily=False | True)
        └─ get_roster()  → the frozen 491 station IDs from raw.stations

        for each station_id:

            [backfill only] skip if the manifest already says "success"

            download_station(station_id)  → (text, error)
                └─ GET csv.gz/by_station/{id}.csv.gz  (timeout 30 s)
                └─ decompress gzip in memory (no disk landing)
                └─ any failure — bad HTTP status, timeout, SSL/connection
                   error, truncated file — returns (None, reason)
                   → manifest: failed, with the reason; continue with next station

            parse_station(text, station_id)
                └─ appends source_file (the station id) to each line

            load_observations(text, daily)
                └─ COPY the file into a TEMP staging table
                └─ INSERT INTO raw.observations SELECT … FROM staging
                   [daily only] WHERE obs_date ≥ today − 90 days
                   ON CONFLICT (station_id, obs_date, element) DO UPDATE
                └─ returns the number of rows written

            record_manifest(station_id, "success", None, rows)
                [backfill only] 0 rows → recorded as failed (a whole history
                can't be empty); in daily mode 0 rows is normal (no recent data)

## Modes

- **Backfill** (`daily=False`): each station's full history, once. Resumable:
  stations already marked success are skipped.
- **Daily** (`daily=True`, run by Airflow): every station is re-downloaded (the
  file always holds the full history), but only the last 90 days are written —
  NOAA revises values for 45–60 days after a month ends.

## One-time reference data

- `run_stations_pipeline()` builds the roster (`raw.stations`) from NOAA's
  inventory. Run deliberately, never on a schedule — re-running it could change
  the station set.
- `run_countries_pipeline()` loads country names (`raw.countries`).

## Key properties

- No disk landing: files are fetched and processed in memory.
- Idempotent: re-running updates rows, never duplicates them.
- Provenance: every row carries `source_file`; `loaded_at` auto-fills (UTC).
- Fault-tolerant: one station's failure is recorded and skipped, never fatal.

## Target table

`raw.observations` (all text except `loaded_at`):

    station_id, obs_date, element, value, m_flag, q_flag, s_flag, obs_time,
    source_file, loaded_at (timestamptz DEFAULT now())
    UNIQUE (station_id, obs_date, element)

Full definitions of every raw and meta table: `sql/schema.sql`.
