# Climate Pipeline

An end-to-end data pipeline that turns ~52 million raw daily weather readings
from NOAA into country-level warming trends: Python ingestion → Postgres →
dbt (with WMO data-quality rules and tests) → Airflow daily refresh → a Tableau
Public dashboard, with an LLM ops agent that checks every run and reports to
Telegram.

## Results

Trend of yearly **daily-high (TMAX)** anomalies, 1990–2025, in °C per decade:

| Country | Warming (°C/decade) | Usable stations |
|---|---|---|
| Germany | +0.56 | 71 |
| France | +0.51 | 40 |
| Spain | +0.47 | 68 |
| Australia | +0.38 | 34 |
| United States | +0.16 | 24 |
| Canada | (+0.41) | 5 — too few to report |
| Japan | (+0.24) | 2 — too few to report |

The European figures match the ~+0.5 °C per decade that WMO/Copernicus report for
Europe over 1991–2021. These are daily **highs**, not mean temperature, so
published figures won't match exactly.

**Dashboard:** [Warming Trends 1990–2025 on Tableau Public](https://public.tableau.com/app/profile/tania.proskurova/viz/climate_dashboard_17955841206750/Climatedashboard)

## Architecture

```
NOAA GHCN-Daily (public S3: noaa-ghcn-pds)
   │  Python: download per station, decompress in memory, idempotent upsert
   ▼
Postgres  raw.*    observations (long format, all text), stations, countries
          meta.*   _load_manifest (per-station load state), _run_history (per night)
   │  dbt
   ▼
staging       stg_observations   types, units (tenths → °C/mm), QC-flag filter
              stg_stations, stg_countries
intermediate  int_station_monthly (table)   per station-month, missing days
              int_station_yearly_validity   valid months per station-year
              int_station_normals           1991–2020 normal per station
marts         fct_station_yearly            valid station-years only
              fct_station_anomalies         yearly value − station normal
              fct_country_yearly_anomalies  country-year average anomaly
              fct_country_trends            slope (°C/decade), reportable flag
   │  CSV export
   ▼
Tableau Public dashboard

Airflow DAG climate_daily (05:15 UTC):
  load_observations ──┬──> dbt_run ──> dbt_test ───┬──> ops_agent ──> Telegram
                      └──> record_run_history ─────┘        │ on failure
                                                            ▼
                                                      triage agent (reads the log)
```

One storage system: `raw`, `meta` and `analytics` are schemas inside one Postgres
database, not separate tiers.

## How it works

### Ingestion (Python)
- **Station roster:** 491 stations in 7 countries (US, Japan, Australia, Canada,
  Germany, Spain, France), each with both TMAX and precipitation records spanning
  1990–2025, capped at 75 per country. The roster is **frozen** in `raw.stations`;
  the daily load reads it, so the station set can't drift by itself.
- **Idempotent load:** `COPY` into a temp table, then
  `INSERT … ON CONFLICT (station_id, obs_date, element) DO UPDATE`. Re-running
  never duplicates.
- **Two modes:** backfill loads each station's full history once and is
  resumable via the manifest; **daily mode** re-downloads every station but
  upserts only the last 90 days (NOAA revises data for 45–60 days after a month
  ends).
- **Per-station fault tolerance:** a timeout, SSL error or bad HTTP status marks
  that station as failed, with the reason in the manifest, and the run continues.

### Transformation and data quality (dbt)
- **QC flags:** values that failed NOAA's quality checks are dropped in staging.
- **Completeness (WMO-based):** a month is valid with at most 5 missing days; a
  year needs all 12 months valid. About 69% of station-years pass.
- **Normals:** each station's 1991–2020 average, required to have at least 24 of
  the 30 years (WMO's 80% rule).
- **Anomalies and trends:** anomaly = yearly value − station normal; the country
  trend is the least-squares slope (`regr_slope`) of yearly country anomalies,
  × 10 for °C per decade. A country's trend is reportable only with at least 10
  usable stations.
- **Tests:** 16 dbt tests on the marts (`not_null`, uniqueness of each table's
  grain, and `relationships` so no station appears that isn't in the roster).

### Orchestration (Airflow)
- Runs daily at 05:15 UTC with `max_active_runs=1`, `catchup=False`.
- `dbt_run` only runs after a successful load. `record_run_history` and
  `ops_agent` use `trigger_rule="all_done"`, so a failed night is still recorded
  and reported.
- `meta._run_history` keeps one summary row per night (stations, rows, zero-row
  stations, failures), which is how "normal" volume becomes measurable.

### Agents (Claude Agent SDK): ops agent + triage agent
After every run, an **ops agent** checks the run and sends a short Telegram
report: what failed, the dbt test results, volume compared with recent nights,
why it failed, and what to do.

When a task failed, the ops agent delegates the *why* to a **triage agent**
(orchestrator → specialist). The triage agent reads that task's Airflow log and
returns three lines: cause, evidence (the log line and its time), fix. It is
called once per failed task, as a tool of the ops agent.

Both are built on least privilege:
- **ops agent:** three read-only tools (Airflow task states via the REST API,
  dbt's `run_results.json`, the run history), `ask_triage`, and **one** narrow
  action tool (Telegram, fixed recipient). It cannot read logs.
- **triage agent:** one read-only tool, the failed task's log. It cannot send
  anything; the ops agent owns the report.
- `run_id` is set by the code from Airflow, never chosen by a model, so both can
  only look at tonight's run.
- no built-in tools (no shell, no file access); a turn limit on each;
- a dedicated Postgres role, `ops_agent`, that can only `SELECT` from
  `meta._run_history`;
- explicit checks for stale inputs (yesterday's dbt results, a missing history
  row) before trusting them.

The log reaches the triage agent trimmed: only timestamp, level and message per
line, in order, not filtered by level (the real exception is often an INFO line
printed by the script, while the ERROR line is generic), with traceback frame
lines removed. If triage itself fails, the report still goes out and says the
cause is unknown.

A report costs about $0.001; triage runs only on nights with a failure.

## Repository layout

```
fetch_observations.py      download, parse, load observations
fetch_stations.py          one-time roster build (raw.stations)
fetch_countries.py         country names (raw.countries)
record_manifest.py         manifest helpers, frozen-roster reader
ingestion_pipeline_run.py  entry points: observations (backfill / daily),
                           stations, countries
climate_dbt/               dbt project (staging, intermediate, marts, tests)
dags/climate_daily.py      Airflow DAG
agent/tools.py             the agents' tools (plain Python functions)
agent/run.py               ops agent (orchestrator, sends the report)
agent/triage.py            triage agent (reads a failed task's log)
sql/                       schema, run-history insert, agent's read-only role
start_airflow.sh           starts Airflow with the repo's dags folder
tableau/                   dashboard workbook
DECISIONS.md               every design decision, with the reasoning
```

## Running it

Requirements: Python 3.11, PostgreSQL 16, and a database named `climate`.

1. **Python packages** (project venv): `pip install -r requirements.txt`
   (pinned versions; the main ones are `requests`, `psycopg2-binary`,
   `dbt-postgres` and `claude-agent-sdk`). Airflow 3.3 goes in its **own** venv,
   `~/airflow-venv`, installed with Airflow's constraints file — it is
   deliberately not in requirements.txt.
2. **Tables:** `psql climate -f sql/schema.sql`, then
   `psql climate -f sql/ops_agent_role.sql`.
3. **Reference data and backfill:**
   ```
   python -c "from ingestion_pipeline_run import run_countries_pipeline; run_countries_pipeline()"
   python -c "from ingestion_pipeline_run import run_stations_pipeline; run_stations_pipeline()"
   python -c "from ingestion_pipeline_run import run_observations_pipeline; run_observations_pipeline()"
   ```
4. **dbt:** configure a `climate_dbt` profile in `~/.dbt/profiles.yml` (Postgres,
   database `climate`, schema `analytics`), then from `climate_dbt/`:
   `dbt run && dbt test`.
5. **Secrets:** a `.env` file (gitignored) with `ANTHROPIC_API_KEY`,
   `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`.
6. **Airflow:** `./start_airflow.sh`, then switch on `climate_daily` at
   http://localhost:8080.

The dbt lineage graph: `dbt docs generate && dbt docs serve` from `climate_dbt/`.

## Known limitations

- Temperature only: daily highs (TMAX) are modeled; precipitation is loaded but
  not yet modeled (it needs its own completeness rule).
- Coverage is uneven: Canada and Japan have too few usable stations for a
  reliable trend, and the station set varies slightly from year to year.
- Runs locally on a laptop: Airflow only runs while the Mac is awake.
- Triage is only as good as the log: if the log doesn't show the cause, the
  report says so instead of guessing.

## How this was built

Built with AI assistance (Claude), used as a tutor and pair programmer: it
explained concepts, laid out options and wrote parts of the code. I set the
requirements, chose between the options, tested every step against the real data,
and documented each decision and its reasoning in DECISIONS.md.

## Design decisions

Every choice, with the alternatives considered and rejected, is in
[DECISIONS.md](DECISIONS.md). The ingestion flow in detail is in
[PIPELINE.md](PIPELINE.md).
