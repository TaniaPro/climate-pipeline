# Decisions

## 2026-07-24

**Python 3.11.9, not 3.12**
Airflow lags behind the newest Python. Pinned with pyenv local so only
this folder uses it.

**Postgres, not Snowflake**
Free and never expires. A trial account would kill the project in 30 days.
> UPDATED 2026-08-07: reasoning revised — the primary case for Postgres over
> a cloud warehouse is scale-fit and ops overhead, not cost. See "No cloud
> warehouse (Redshift/Snowflake)" under 2026-08-07.

**data/ is gitignored**
Raw files are re-downloadable. Repos should hold code, not data.
> SUPERSEDED 2026-08-07: ingestion no longer lands raw files on disk at all —
> it fetches from S3 into memory and loads straight to Postgres. No data/ dir
> of raw CSVs exists in the current design. Kept for history. See "Target
> architecture" and "Source: read from public S3 bucket" under 2026-08-07.

**Forced IPv4 in fetch_observations.py**
requests hung forever on NOAA. curl worked. getaddrinfo showed IPv6
addresses listed first — Python tried them and stalled, curl fell back
to IPv4 automatically. Fixed by setting allowed_gai_family to AF_INET.
> SUPERSEDED 2026-08-07: source moved from the NOAA HTTP endpoint to the public
> S3 bucket (noaa-ghcn-pds), which doesn't have the IPv6-hang problem. The IPv4
> workaround is no longer the ingestion path. Kept for history — it's the reason
> S3's reliability was a deciding factor. See "Source: read from public S3
> bucket" under 2026-08-07.

## 2026-07-31

**Eight countries: SP, PO, FR, IT, GM, UK, GR, IS**
Chose European + Mediterranean + Israel stations for the project. These
regions had the strongest recent heat anomalies (2023-2026 heat domes) and
have long, reliable station records — which matters because the project
shows a long-term trend, not single hot days.
> SUPERSEDED 2026-08-01: switched to 7 data-rich countries across 4 continents
> (see "Went global instead of Europe-only"). Kept for history.

**FIPS codes, not ISO**
NOAA uses FIPS country codes, which differ from ISO. E.g. UK is "UK" in
FIPS but "GB" in ISO; Germany is "GM" not "DE". Using ISO codes would have
silently returned zero stations for those countries. Got codes from NOAA's
ghcnd-countries.txt.

**Filter by first 2 characters of station ID**
Station IDs are fixed-width; chars 0-1 are the FIPS country code. Filter
with line[:2] in the country list — checked "starts with", not "contains",
to avoid matching the code elsewhere in the ID.

## 2026-08-01

**Went global instead of Europe-only**
Switched from 8 European/Mediterranean countries to 7 data-rich countries
across 4 continents: US, Japan, Australia, Canada, Germany, Spain, France.
A global warming story is stronger than a regional one, and the European
set had too few long-record stations in small countries (Israel 4, Greece 8).
Chose countries for both warming signal and data availability.

**Require BOTH TMAX and PRCP, not either**
A station qualifies only if it has long records (1990-2025) for both
temperature and precipitation. Lets me study temp and rainfall at the same
place over the same period. Built via two sets (tmax_ok, prcp_ok) and their
intersection.

**Cap at 75 stations per country**
US and Australia had thousands of qualifying stations (5369, 2756) and would
dominate an uncapped dataset. Capping at 75 keeps it balanced and global.
Final result: 491 stations (US/SP/AS/JA/GM at 75, FR 68, CA 48).

**Inventory file lives at a different path than the CSVs**
Station CSVs: /data/global-historical-climatology-network-daily/access/
Metadata (inventory, stations): /pub/data/ghcn/daily/
Wrong path returns an HTML error page with status 200 — so check content,
not just status code.

## 2026-08-07

**Target architecture (end-to-end shape)**
NOAA public S3 (noaa-ghcn-pds)
  -> Python ingestion (fetch + parse in memory, no disk landing)
  -> Postgres `raw` schema (long/EAV observations + normalized stations)
  -> dbt (staging -> marts: typed, pivoted, aggregated wide tables)
  -> PySpark for heavy analytical aggregation
  -> LangGraph/Ollama agent layer (later stage)
All orchestrated by Airflow on a schedule (recurring incremental, not one-shot).
One storage system (Postgres); raw/staging/marts are schemas inside it, not
separate tiers. The stack is cloud-shaped: Postgres maps to Redshift/Snowflake
and local execution to managed Airflow as a substrate swap if scale later
demands it — no redesign.

**No Kafka**
Kafka is for unbounded, real-time streams. GHCN is finite, batch, historical
(491 files, 1990-2025). Streaming transport solves a problem this data doesn't
have — at real streaming volume it would earn its place, but here it's pure
overhead. (Also rejected topic-per-station: high-cardinality dimensions belong
as a message key, not as topics — moot since no Kafka.)

**No HDFS**
HDFS exists to store datasets too large for a single disk, spread across a
cluster of nodes. This data is tens of millions of rows — it fits on one
ordinary disk with room to spare, so there's nothing to distribute, no matter
how many nodes could be provisioned. Standing up and maintaining a NameNode/
DataNode cluster is cost and ops burden with no benefit at this size. And it
wouldn't be the choice even at large scale: modern "distributed storage" is
object storage (S3/GCS) queried by Spark/Trino, not a self-managed HDFS
cluster. Wrong tool at both ends — unnecessary here, legacy at scale.

**No cloud warehouse (Redshift/Snowflake) — Postgres**
Redshift is an MPP warehouse built and priced for hundreds of GB to petabytes
with heavy concurrent scans. This workload is tens of millions of rows —
Postgres handles it single-node for years before hitting a ceiling. Running
Redshift now means paying monthly for a cluster, plus the ops time to tune,
vacuum, and manage IAM/VPC/node sizing, to store a fraction of the data it's
designed for: cost and operational overhead with no matching benefit at this
scale. Postgres is one service with near-zero admin. There's no downside to
starting here — the whole stack (raw/staging/marts schemas, dbt, SQL) lifts to
Redshift or Snowflake as a substrate swap if data volume later forces the
upgrade. Right tool for the actual scale; upgrade when the data demands it.

**Single tier: Postgres only (no separate file-lake tier)**
A two-tier lake-then-warehouse split exists for reasons that don't apply here:
(1) schema-on-read — a lake lands raw files of any/unknown structure before
modeling, letting you re-model without re-ingesting; (2) one raw source feeding
many consumers — warehouse plus ML plus other teams reading the same files;
(3) replay — immutable raw files let you rebuild the warehouse differently
without re-fetching. This project has one uniform format (GHCN CSVs), one
consumer (this analysis), and cheap replay (re-fetch from NOAA's public S3, or
reload from the immutable raw schema). None of the three benefits are needed, so
the lake tier is cut. One storage system; raw/staging/marts are schemas (layers)
inside Postgres, not separate tiers. If a second consumer or mixed-format
sources appear later, a file lake in front becomes justified — a clean addition,
not a rework.

**Raw stored in Postgres, not Parquet files**
Parquet is a plain file: no keys, no constraints, no transaction if a load
half-fails. Raw is loaded incrementally and must be idempotent and safe on
partial failure — that wants a database. Parquet's advantage (cheap columnar
scans at massive scale) doesn't apply at this volume. Parquet still used later,
for the PySpark aggregation stage — right tool, different layer.

**Source: read from public S3 bucket (noaa-ghcn-pds), not the HTTP endpoint**
S3 wins on four points: (1) sidesteps the IPv6 hang that forced the IPv4 fix on
the HTTP endpoint; (2) built for bulk programmatic access, not occasional web
downloads; (3) exposes per-file Last-Modified + ETag metadata for cheap change-
detection without downloading the file; (4) supports listing the bucket
programmatically. Cost: needs boto3 + anonymous access (--no-sign-request).

**No SNS/SQS push ingestion — scheduled polling instead**
NOAA offers an SNS topic (NewGHCNObject) for event-driven new-data pushes.
Rejected for three reasons:
  1. No latency need — long-term trend data (1990-2025); minutes-fresh vs
     day-fresh is irrelevant to a decades-long signal.
  2. No need for push — the source updates ~daily; a scheduled poll catches
     every update without an AWS account, an SQS queue, and credentials.
  3. The data isn't final when it lands — GHCN revises recent observations for
     ~45-60 days after month-end. Reacting to pushes means reprocessing dates
     still settling. A scheduled poll + trailing-window upsert absorbs
     revisions naturally.
Cost note: SQS would have stayed within the permanent 1M-request/month free
tier — but only by polling the queue from the scheduler, NOT via Lambda (a
Lambda-triggered queue idle-polls ~130k-1.7M requests/month and can exhaust
the free tier while doing nothing). Cost wasn't decisive; fit was.

**File model: one file per station, rewritten in place**
NOAA does NOT publish a new file per day. Each station has ONE file holding its
full history; updates rewrite that same file (new recent rows + revised older
rows). Nothing inside the file marks what changed — no update/version column.
So "did it change" is answered by file-level signals (S3 Last-Modified / ETag /
content hash), and "what changed" is handled by upsert on load.

**raw.observations is long (EAV), not wide**
GHCN access files are wide (a column pair per element) and the element set
varies by station. Mirroring wide means the raw schema changes every time a new
element (AWND, TAVG, WTxx...) appears. Long — (station_id, obs_date, element,
value, attributes) — makes the element name data instead of structure, so the
table shape is frozen and absorbs any element as rows. Cost is more rows per
station/day; acceptable for a raw landing layer whose job is to swallow
anything without schema churn. Wide/split comes back later, built by dbt in
staging/marts (long to land, wide to analyze — layer determines shape).

**Station facts split into raw.stations (normalization)**
LATITUDE/LONGITUDE/ELEVATION/NAME are identical on every row for a station —
they depend on station_id alone, not on the observation key. Kept in
observations they'd be duplicated ~24k times per station and risk update
anomalies (a half-finished coordinate fix leaves contradictory values). Split
into raw.stations keyed by station_id (a fact lives in exactly one place);
station_id is the foreign key linking the tables.

**Pipeline is recurring incremental, not one-shot**
GHCN updates ~daily and reconstructs weekly, so this isn't a backfill-and-stop
job — it runs on a schedule. This is what justifies Airflow existing at all.

**Load strategy: per-station backfill-or-incremental via the load manifest**
Per station, each run: if the station has no successful load in the manifest ->
full-history backfill. If already loaded -> pull a trailing recent window and
upsert. Window padded to ~90 days to safely cover NOAA's 45-60 day revision
cycle (padding is nearly free — extra days are no-op overwrites; too small a
window would miss revisions). Upsert keyed on (station_id, obs_date, element):
new rows insert, revised rows overwrite. The load manifest (station_id, status,
row_count, loaded_at) is the backfill-vs-incremental switch — per-station,
survives crashes, auto-handles brand-new stations. Not a global "first run"
flag.

## 2026-08-08

**Source layout: csv.gz/by_station/, decompressed in-flight**
Verified against the live bucket (noaa-ghcn-pds), not just docs. The bucket
exposes data both by_station and by_year, in csv / csv.gz / parquet.

Chose by_station, not by_year: the project loads 491 specific stations' full
history. by_station lets me fetch exactly those files by ID (csv.gz/by_station/
{station_id}.csv.gz); by_year would download all ~133k global stations per year
and discard 99.6%. Year filtering happens at load time in code, so by_station's
lack of a year filter costs nothing. by_station also matches the per-station
architecture (per-station manifest, backfill-or-incremental, station_id key).

Chose csv.gz over csv: ~10x smaller over the wire (verified: ACW00011604 is
41 KB as .csv vs 4 KB as .csv.gz; AE000041196 is 2 MB vs 254 KB). Downloaded
gz is decompressed in memory and parsed — never written to disk (consistent
with no-disk-landing).

Path pattern: csv.gz/by_station/{station_id}.csv.gz

Note for change-detection (still open): the whole by_station set is regenerated
in bulk each refresh cycle (all files show near-identical Last-Modified
timestamps), so Last-Modified changes on nearly every file every cycle whether
or not its data changed — a weak "did the data change" signal. A content hash
would be needed to catch "regenerated but identical." Decide skip-strategy later.

**Dataset documentation reference**
Authoritative field/format definitions for GHCN-D come from the awslabs
open-data-docs README (github.com/awslabs/open-data-docs/tree/main/docs/noaa/
noaa-ghcn): observation row format (ID, DATE, ELEMENT, DATA_VALUE, M/Q/S flags,
OBS-TIME), full element definitions, source-flag priority order, and the fixed-
width specs for ghcnd-stations.txt and ghcnd-inventory.txt. Use it as the
reference for parsing positions and element meanings rather than guessing.

**raw.stations sourced from ghcnd-stations.txt, not the observation files**
Station metadata (lat/lon/elevation/name/state/WMO) is available two ways: (a)
repeated on every row of each observation CSV, or (b) as a dedicated one-row-
per-station file, ghcnd-stations.txt. Chose (b): it's the authoritative source
that treats station facts as station facts (matches the normalization decision
to keep them in raw.stations, not duplicated across observation rows), it has
fields the observation CSVs lack (STATE, GSN/HCN flags, WMO ID), and it's one
small file to load instead of parsing 491 observation files and de-duping their
repeated coordinate columns. Fixed-width (not CSV) — parse by column positions,
same style as ghcnd-inventory.txt:
  ID 1-11, LATITUDE 13-20, LONGITUDE 22-30, ELEVATION 32-37, STATE 39-40,
  NAME 42-71, GSN 73-75, HCN/CRN 77-79, WMO 81-85.
Lives on S3 at noaa-ghcn-pds/ghcnd-stations.txt (consistent with S3 source).
> Positions verified against a real line on 2026-08-29 (see that entry) — the
> Python slices are [0:11], [12:20], [21:30], [31:37], [38:40], [41:71].

**Considered and rejected: superghcnd_diff for change-detection**
superghcnd is a separate distribution of the same data as one merged file,
published daily as superghcnd_full (entire dataset, ~tens of GB) and
superghcnd_diff (only rows changed since the last run, across all stations).
The diff file directly states "what changed" — tempting for change-detection.
Rejected because it doesn't fit this project's scale or architecture:
  1. It's all-stations — using it means downloading every station on Earth's
     daily changes and filtering to our 491 (the by_year problem we already
     rejected).
  2. It overturns the load model — full+diff is "load the whole blob once, then
     apply daily deltas," vs. our per-station-file + trailing-window upsert.
  3. Our incremental strategy already handles revisions: re-pull the 491
     stations' trailing ~90-day window and upsert catches both new and revised
     rows, scoped to exactly our stations, no giant-file filtering.
The diff is built for mirroring the ENTIRE GHCN dataset, where re-pulling
everything daily is infeasible so a delta is essential. At 491 stations,
re-pulling a small window is trivial — the delta solves a problem we don't have,
at the cost of an all-stations download and an architecture rewrite. Same
scale-fit logic as the other rejections.

**by_station file format: long/EAV, no header, 8 comma fields**
Confirmed by fetching a real station (ACW00011604). The by_station CSV is
already long/EAV — one row per station/date/element — NOT the wide format the
older access/ CSVs used. So no wide->long pivot is needed in parsing; the source
arrives in the target shape. No header row. Fields, in order:
  station_id, date (YYYYMMDD), element, value, m_flag, q_flag, s_flag, obs_time
Example: ACW00011604,19490101,TMAX,289,,,X,

**Fetch rewritten to S3, IPv4 hack removed, verified working**
download_station now fetches csv.gz/by_station/{id}.csv.gz from S3, decompresses
in memory (gzip.decompress on response.content — bytes, not .text), returns text,
no disk write. The old NOAA HTTP endpoint and the IPv4/allowed_gai_family hack
are gone — S3 doesn't have the IPv6 hang. Tested against ACW00011604: fetched,
decompressed, printed readable rows. download_station_inventory likewise moved to
the S3 URL and no longer writes to disk.

**raw.observations stored fully as text (raw = as-is)**
Every field from the source file is stored as text, no conversion at the raw
layer (dates stay YYYYMMDD strings, values stay integer-tenths strings). Raw
mirrors source; casting/typing happens later in dbt. Columns:
  station_id, obs_date, element, value, m_flag, q_flag, s_flag, obs_time (from
  the file), plus source_file (provenance) and loaded_at (timestamptz DEFAULT
  now()). Table created in the raw schema.
M/Q/S flags kept as three separate columns (the by_station format supplies them
separately), reversing the earlier "packed attributes" idea, which was based on
the wide access/ format.

**Database timezone set to UTC**
ALTER DATABASE climate SET timezone = 'UTC'. timestamptz already stores UTC
internally; this makes display UTC too, so stored and shown match. Removes
session-dependent display confusion for loaded_at.

**No index on raw.observations (yet)**
Raw is a bulk-load landing table, not queried directly for analysis (dbt reads
it once and builds indexed marts downstream). Indexes slow bulk loads, so none
now. A UNIQUE (station_id, obs_date, element) constraint will be added later —
required for the incremental upsert (ON CONFLICT) — which brings its own index
for correctness, not query speed.
> DONE 2026-08-27: the UNIQUE constraint was added and the loader now upserts.

**Code structure: nothing runs on import**
fetch_observations.py was a script with loose top-level code that ran (and hung)
on import. Refactored to only define functions — download_station,
download_station_inventory, parse_station, select_stations (selection logic
wrapped, returns the station IDs) — with a __main__ block that runs the selection
count only when executed directly.

## 2026-08-22

**Loader: COPY into raw.observations, with source_file provenance**
load_station bulk-loads a station's parsed text into raw.observations via
Postgres COPY (FROM STDIN, FORMAT csv), not row-by-row INSERT — COPY is built
for bulk and the source grows over time (daily updates + revisions), so bulk is
the right fit. psycopg2 (already installed) is the driver; copy_expert feeds the
text through a cursor.

parse_station stamps each line with source_file (the station id) before loading,
so COPY fills 9 columns: the 8 from the file (station_id, obs_date, element,
value, m_flag, q_flag, s_flag, obs_time) + source_file. loaded_at is not in the
COPY list — it auto-fills from the table's DEFAULT now(). source_file is kept for
future issue investigation (which file a row came from).

Note COPY does the field-splitting itself, so parse_station does NOT split lines
into fields — it only appends provenance. The line already ends in a trailing
comma (empty obs_time), so appending ",{id}" lands the id in source_file and
leaves obs_time empty: ...,X, -> ...,X,,ACW00011604 (9 fields).

Verified end-to-end on ACW00011604: 1231 rows loaded, all columns correct,
source_file populated, loaded_at stamped in UTC.
> SUPERSEDED 2026-08-27: the append-only COPY-straight-into-raw.observations was
> replaced by the idempotent COPY-to-staging + upsert (see 2026-08-27). The
> provenance / column-mapping details above still hold.

## 2026-08-27

**Idempotent loader via upsert (COPY to staging, then INSERT ON CONFLICT)**
Reworked load_station so re-running is safe (no duplicate rows). COPY can only
append and can't do ON CONFLICT, so the loader now: (1) CREATE TEMP TABLE staging
with the 9 loaded columns; (2) COPY the text into staging (fast bulk load); (3)
INSERT INTO raw.observations SELECT ... FROM staging ON CONFLICT (station_id,
obs_date, element) DO UPDATE SET value/flags/obs_time/source_file = EXCLUDED.*.
New rows insert; rows matching an existing key update in place. Temp table is
auto-dropped at session end (no cleanup, no cross-run collision). loaded_at is
not overwritten on update — keeps its original insert time.

Prerequisite done first: TRUNCATEd the one-station test data (clean slate), then
added UNIQUE (station_id, obs_date, element) on raw.observations — the constraint
the upsert keys on.

Verified idempotent: loaded ACW00011604 (1231 rows), loaded the exact same data
again, count stayed 1231 — the second load updated in place instead of
duplicating.

**Content hash considered and rejected (for now)**
Considered hashing rows/files to detect changes. Rejected: the upsert already
makes re-loads correct (a revised value overwrites via DO UPDATE), so a per-row
hash is redundant. A file-level hash would only help SKIP unchanged files (an
optimization, not correctness) and belongs in the load manifest, not in
parse_station — deferred to the change-detection decision.

**run_pipeline() orchestrates the full loop**
New file ingestion_pipeline_run.py imports the functions from fetch_observations
and runs the chain for every station: select_stations() -> for each id ->
download_station -> parse_station -> load_station. Orchestration kept separate
from the piece functions so the pieces stay reusable/testable. A None guard skips
any station whose download failed (if text is None: continue), so one bad fetch
doesn't kill the whole run. Progress is printed per station (i/total).

**Full backfill loaded**
Ran run_pipeline over all 491 stations. Result: 52,454,918 rows in
raw.observations across 495 distinct stations. This is the whole ingestion layer
working end to end at full scale.

**Raw holds 495 stations (491 + 4 test leftovers) — filter in dbt, don't delete**
The backfill table has 495 distinct stations, but the selected set is 491. The
extra 4 are leftovers from earlier test loads (e.g. ACW00011604 and slice-test
stations not in the 7-country set). Decided NOT to delete them from raw: a DELETE
against 52M rows is riskier than the problem, and filtering belongs in dbt
staging anyway. The staging model will restrict observations to the 491 (by
joining against raw.stations / the selected list). Consistent with the
raw-absorbs-everything principle — raw lands faithfully; curation happens
downstream. A clean truncate + reload would also give exactly 491 if ever wanted.
> SUPERSEDED 2026-10-11: orphans grew to 245 stations / 28.7M rows after the
> selection change; deleted from raw instead. See 2026-10-11.

**Docs: README + PIPELINE.md**
Added PIPELINE.md (end-to-end ingestion flow) and rewrote README.md, which was
stale (still described the abandoned 8-country European set and marked Postgres
"planned"). README now reflects the real 7-country global set, the working
Postgres ingestion, accurate architecture, and a status checklist. Keep both
current as later stages land.

## 2026-08-29

**raw.stations loaded from ghcnd-stations.txt (491 stations)**
Built the station-metadata side of the raw layer, in a new file fetch_stations.py:
  1. download_station_meta_data() — fetches ghcnd-stations.txt from S3 (plain
     .txt, not gzipped), returns lines. Same S3-source pattern as the inventory.
  2. parse_stations_meta_data() — fixed-width parse (slice by column position,
     strip padding), filtered to our 491 via set(select_stations()) for O(1)
     membership against ~127k lines. Returns (station_id, latitude, longitude,
     elevation, state, name) tuples.
  3. load_stations() — upserts into raw.stations.
Column positions verified against a real line (repr), not just docs:
  [0:11] id, [12:20] lat, [21:30] lon, [31:37] elev, [38:40] state, [41:71] name.
Verified: 491 rows in raw.stations, all fields clean, loaded_at stamped UTC.

**station_id is the PRIMARY KEY on raw.stations**
Unlike raw.observations (a station has thousands of rows, so the key is the
composite station_id+obs_date+element), each station appears exactly once here,
so station_id is a natural primary key — enforces uniqueness, indexes the join
column dbt will use, and enables the upsert.

**Simple upsert load (execute_values + ON CONFLICT), not COPY-to-staging**
raw.stations is tiny (491 rows), so the bulk COPY-to-staging machinery used for
the 52M-row observations isn't needed. Used psycopg2 execute_values to insert all
rows in one statement with ON CONFLICT (station_id) DO UPDATE. Right tool for the
scale — bulk COPY for millions of rows, single-statement upsert for hundreds.

**Orchestrator split into two named pipelines**
ingestion_pipeline_run.py now has run_observations_pipeline() (loops 491 stations:
download -> parse -> load, with None-skip + progress) and run_stations_pipeline()
(one file, all stations at once: parse -> load — no loop needed). Renamed from the
old generic run_pipeline.

**Raw layer complete**
Both raw tables are now loaded: raw.observations (52.5M rows) and raw.stations
(491). This is the full raw ingestion layer — the foundation for dbt
staging/marts.

## 2026-09-12

**Load manifest (meta._load_manifest) — resumability + per-station status**
Added a dedicated `meta` schema (operational bookkeeping, kept separate from
`raw` data) with a load-manifest table: station_id (PK), status, error,
row_count, updated_at (timestamptz DEFAULT now()). One row per station recording
its load outcome. Statuses tracked: 'success' and 'failed' (skipped 'in_progress'
— idempotent upserts make a half-load safe to redo, so absence-of-success already
signals "not done"; in_progress would only add live-run visibility, not
correctness).

Three helper functions (record_manifest.py):
  - record_manifest(station_id, status, error, row_count) — upserts the outcome
    (ON CONFLICT (station_id) DO UPDATE, so a retry overwrites the prior attempt;
    updated_at = now() on update, not EXCLUDED, to stamp the latest attempt).
  - is_loaded(station_id) — SELECT 1 ... WHERE status='success'; returns True/False.
    Only 'success' counts, so failed stations are retried, not skipped.
  - load_observations now returns cursor.rowcount (rows upserted) so the loop can
    record row_count.

Wired into run_observations_pipeline: per station — skip if is_loaded (resumability),
record 'failed' if download returns None, else load + record 'success' with row_count.
Verified: loaded a slice, manifest populated with real row counts; is_loaded returns
True for a recorded station (would skip it) and False for failed/unrecorded ones.

**Deterministic station selection (sorted)**
select_stations() built the list from a set (unordered), so both the selected 491
AND their order varied run to run — which made slice-testing misleading and
weakened resumable ordering. Fixed by iterating sorted(both) in the cap loop
(makes WHICH 75-per-country survive deterministic) and returning sorted(station_ids).
Now the same 491 in the same order every run. Verified: 491, same per-country
counts (AS/GM/JA/SP/US=75, FR 68, CA 48), first IDs stable (ASM00094299...).
> NOTE 2026-09-25: this change is what caused the roster/data drift bug — the
> selection changed after raw.stations had already been loaded from the old one.
> See "BUG: roster/data drift" under 2026-09-25.

**Function rename for clarity**
load_station -> load_observations (loads observation rows) and load_stations ->
load_station_metadata (loads the stations table). The one-letter singular/plural
difference was a footgun. Pure rename across definitions, imports, call sites,
and docs; DECISIONS.md left unchanged (records the names as they were at each
dated decision).

## 2026-09-25

**dbt set up and connected (climate_dbt project)**
Installed dbt-core 1.12.5 + dbt-postgres 1.11.0 in the project venv. `dbt init`
scaffolded climate_dbt/ but its interactive password prompt looped (the local
Postgres had no password to give), so the connection profile was written by hand
in ~/.dbt/profiles.yml — which lives outside the repo, so credentials never reach
git. The profile block name must match `profile:` in dbt_project.yml.

Key thing to remember: the `schema: analytics` line in profiles.yml is what
directs where dbt builds EVERY model — nothing in the SQL says it. dbt wraps your
SELECT as `CREATE VIEW <target_schema>.<filename>`, taking the schema from the
profile and the object name from the .sql filename.

**First staging models: stg_stations, stg_observations**
Declared raw.observations and raw.stations as dbt sources (_sources.yml), then:
  - stg_stations — casts latitude/longitude/elevation text->numeric, NULLIF('')
    on state.
  - stg_observations — to_date(obs_date,'YYYYMMDD') (a plain ::date cast FAILS on
    the no-dashes format), value::integer, NULLIF('') on the flags, and filters to
    the 491 with `WHERE station_id IN (SELECT station_id FROM {{ ref('stg_stations') }})`.
Both default to views. {{ source() }} references a raw table; {{ ref() }} references
another dbt model (and gives dbt the dependency order).

Why filter in staging when ingestion already selects 491: ingestion controls what
gets FETCHED, but raw accumulates strays (test loads, older selections). Staging
enforces "exactly the 491" rather than trusting upstream — each layer defends its
own correctness instead of assuming the one above is clean.

**BUG: roster/data drift after changing select_stations() — stg_observations
showed only 312 of 491**
Symptom: stg_stations = 491, raw.observations = 736 distinct stations, but
stg_observations = 312; the manifest claimed 500 successes and zero failures.

Root cause: the 2026-09-12 sorting change. Adding sorted(both) before the
per-country cap changed WHICH 75 stations survive per country, so select_stations()
began returning a different 491. raw.stations (loaded 08-29, pre-sort) still held
the OLD roster, while later pipeline runs loaded observations for the NEW 491. The
dbt filter matched new data against the stale roster, leaving only the overlap.
Counts decomposed exactly (491 + 9 + 236 = 736), confirming a selection/temporal
mismatch — not an ID-format problem and not a load failure.

Fix: truncate raw.stations, reload from the current select_stations(). Truncate was
required because load_station_metadata upserts and never deletes — a plain re-run
would have left the old stations in place. After the reload, stg_observations = 491.
No observation re-fetch was needed: the data was already there; only the roster was
stale.

**Jinja typo in stg_stations.sql**
`{ { source('raw','stations') } }` (spaces inside the braces) — invalid Jinja that
would have broken the next dbt run. The live Postgres view still worked because it
had compiled before the edit. Fixed to `{{ source(...) }}`.

**Fixed: 0-row loads were being recorded as "success"**
load_observations returns cursor.rowcount, but the pipeline recorded "success"
regardless of the value. A station whose download returned HTTP 200 with an empty
body would load 0 rows, be marked success, and then be skipped forever by
is_loaded — a silent, permanent gap (only the status code was checked, never the
content). Exactly the class of confusion that caused the roster-drift debugging
above, so fixed rather than deferred: a 0-row load is now recorded as failed
("loaded 0 rows") and the station is retried on the next run.

**Credentials: removed the DB password entirely**
The Postgres password had been exposed, so it was retired. Rather than rotating it,
removed it altogether (ALTER USER ... WITH PASSWORD NULL) — the database is
local-only, listening on localhost, holding public NOAA data, and uses trust auth,
so a password guarded only against an attacker already on the machine.
profiles.yml now has `user: "{{ env_var('DBT_USER') }}"` and `pass: ""`.
Note: dbt-postgres REQUIRES the `pass` key to exist — omitting it fails with
"'password' is a required property" — so it's present but empty. No secrets in
profiles.yml at all.

## 2026-10-11

**Frozen roster: raw.stations is the single source of truth**
The roster-drift fix on 09-25 (rebuild raw.stations) was not hermetic — it relied
on remembering to rebuild whenever selection criteria changed. That discipline had
already failed once. Worse, NOAA adding stations upstream could shift which 75
survive the per-country cap, changing the 491 with no code change at all.

Decided the roster should be STABLE, not live: a warming-trend analysis compares
the same places across years, so a moving station set would muddy the signal.
Changing the population should be a deliberate act, not a side effect of an
upstream refresh.

Implementation: added get_roster() (SELECT station_id FROM raw.stations ORDER BY
station_id, flattened to a list of strings). run_observations_pipeline() now calls
get_roster() instead of select_stations(). select_stations() stays as the one-time
roster-BUILDING tool, documented as such, called only via run_stations_pipeline().

This removes the two-sources-of-truth (computed vs. stored) that caused the drift
bug. There is now only one list, so there is nothing to drift against — structural,
not disciplinary.

**Ops note: stale postmaster.pid blocked Postgres startup**
After a reboot, Postgres refused to start: "lock file postmaster.pid already
exists ... Is another postmaster (PID 726) running?". PID 726 turned out to be
BTLEServerAgent — the OS had recycled the PID from an old Postgres run, so the
stale lock pointed at an unrelated process. Verified with `ps -p 726` BEFORE
deleting (removing a live server's lock file can corrupt data), then removed the
lock and restarted; automatic WAL recovery ran cleanly. Also had to `brew update`
first — `brew services` was broken by a formula/Homebrew version mismatch
("undefined method 'stop_timeout'").

**Deleted orphan observations from raw (28.7M rows, 245 stations)**
After the roster-drift fix, raw.observations still held data for 245 stations
not in the roster — residue from abandoned selections (pre-sort runs, test loads).
That was 28,713,506 rows, roughly a third of the table. The staging filter hid
them from analysis, but every stg_observations read still scanned and discarded
them.

Reversed the 2026-08-27 "filter in dbt, don't delete" decision: that was made for
4 test leftovers, where a DELETE wasn't worth the risk. At 245 stations / 28.7M
rows the trade flipped — these aren't source data for this project, they're
artifacts of a selection no longer in use, and deleting is safe because raw is
fully re-fetchable from S3.

Process: counted first, then deleted inside a transaction (BEGIN), confirmed the
DELETE count matched the pre-count exactly and distinct stations = 491, then
COMMIT. Ran VACUUM FULL afterwards: DELETE only marks rows dead (MVCC keeps old
versions for open transactions); VACUUM FULL rewrites the table without them and
returns the disk space. A one-off for a mass delete; routine cleanup is left to
autovacuum.

Also removed 9 stale manifest rows (stations no longer in the roster), same
count-then-transaction pattern. Result: raw.stations, raw.observations,
meta._load_manifest and stg_observations all agree on the same 491 stations.

**Drop QC-flagged observations in staging (q_flag)**
GHCN sets q_flag on a value that FAILED one of NOAA's quality checks (e.g. I =
internal consistency, D = duplicate, O = climatological outlier, S = spatial
consistency vs. neighbours, X = bounds check). Measured on TMAX/PRCP: 25,960,621
clean values vs ~30,300 flagged — about 0.1%.

Decision: drop them. One impossible value (say a 70C TMAX) skews a station's
yearly average upward — the worst kind of error in a warming-trend analysis —
while losing 0.1% of the data costs almost nothing.

Where: in staging (stg_observations), not in each mart. Filtering per mart would
make every future mart responsible for REMEMBERING `q_flag IS NULL`; forget it once
and that mart silently includes bad values. That's the same remember-to-do-X
pattern that caused the roster drift. Filtering once in staging makes every mart
clean by construction. Nothing is lost: raw still holds every flagged value for
audit.

Implementation: added `AND (q_flag IS NULL OR q_flag = '')` to the WHERE clause.
Two traps worth remembering:
  - WHERE reads the RAW column, not the SELECT's NULLIF(...) alias — so the check
    must treat both NULL and '' as "no flag".
  - The parentheses are required: SQL evaluates AND before OR, so without them
    `... AND q_flag IS NULL OR q_flag = ''` would let any empty-flag row through
    regardless of station, silently breaking the 491 filter.
Also: dbt models must NOT end with a semicolon — dbt wraps the SELECT in
CREATE VIEW ... AS ( ... ), and a `;` inside ends it early.

Verified: after rebuild, q_flag shows only NULL with 25,960,621 rows — exactly the
pre-filter clean count, so no clean row was lost — and distinct stations = 491.

## 2026-10-17

**No missing-value sentinels (-9999) — verified, nothing to clean**
GHCN's -9999 "no data" code belongs to the fixed-width .dly distribution. Checked
stg_observations: 0 rows with value = -9999. The by_station CSVs simply OMIT days
with no data — a missing day is a missing row, not a fake value. Recorded as a
finding rather than skipped. Consequence that matters later: missing days are
invisible, so completeness has to be measured by counting rows against the
calendar, never by looking for a sentinel.

**No extra plausibility filter on top of NOAA's QC**
Checked the extremes in clean data (values in tenths): TMAX -52.1C to 52.2C,
PRCP 0 to 806.0 mm/day. All plausible: 52C occurs in Australian/US deserts; a
daily HIGH of -52C occurs in Canada's far north in deep winter; the 806 mm day is
Owase, Japan, 1968-09-26 — one of Japan's wettest places, peak typhoon season,
and its q_flag is empty (passed every NOAA check). Its `I` is in s_flag, the
SOURCE flag, not a quality flag.
Decided against a custom range filter: (1) it would catch nothing today; (2)
NOAA's QC already runs a bounds check (q_flag = X), which staging already drops;
(3) badly chosen limits would silently delete real extremes — and in a climate
analysis extremes are signal, not noise.

**Completeness rule for yearly aggregation (WMO-based)**
Problem: a station-year with gaps produces a biased "yearly average" — e.g. a year
missing all of winter averages fake-hot, faking a warming signal.

Measured before deciding (TMAX, 1990–2025):
  - 17,303 station-years exist (vs 491 x 36 = 17,676 — ~370 station-years have no
    TMAX at all; invisible as rows).
  - Under a simple "fewer than 300 days" test, 2,600 (15%) are thin — MORE common
    in the analysis period than overall (11%), because station selection only
    checked that records START by 1990 and END by 2025, never completeness in
    between.
  - Thin years spread: 318 at 290–299 days, 1,194 at 200–289, 729 at 100–199,
    359 under 100.

Why not a total-days threshold: two years with 250 days can differ completely —
gaps scattered across the year (average roughly fine) vs. one whole season
missing (average biased). A day count can't tell them apart; checking coverage
per MONTH can.

Why not a per-station rule (keep stations with a good AVERAGE of days/year): a
station with 35 full years and one 40-day summer-only year averages ~356 days and
passes, yet that one year shows a fake spike in its trend. The problem is a
specific year, not the station — so the rule applies per station-year: drop the
bad year, keep the station's good years.

Rule adopted (domain standard, WMO "3/5 rule" — simpler half first):
  1. A month is valid if it is missing at most 5 days
     (days_in_month - observed_days <= 5).
  2. A year is valid only if all 12 months are valid. A month with zero data has
     no rows at all, so it never counts toward the 12 — the rule catches it
     automatically.
  3. The yearly value will be the average of the 12 monthly averages, so every
     month weighs equally.
  4. The current, unfinished year is always excluded (it is partial by
     definition, even with daily refresh).

Impact: ~70–75% of station-years pass (about 320–370 valid of ~470–487 each
year). Accepted: ~340 valid stations per year is ample for a trend, the rule is
defensible as the WMO standard, and fewer trustworthy values beat more biased
ones. The pass rate is steady across years — no decade disproportionately cut —
so the rule doesn't itself shift the trend.

Where: this needs grouping (station/year/month), so it belongs in the marts layer,
not staging (staging works row by row). Built and measured today as an ad-hoc
query (CTEs: per station-month counts -> per station-year valid months -> totals);
not yet a dbt model.
UPDATED 2026-10-25: implemented as dbt models — two intermediate steps plus one
mart (see 2026-10-25).

Source for the WMO rule: Utah Climate Center, Calculation of Normals
(climate.usu.edu/help/normals.php).

## 2026-10-25

**dbt layering: staging -> intermediate -> marts, named by grain**
Turned the completeness query into dbt models. Split it into one model per step
instead of one big model, so each step can be checked on its own (a wrong count is
traced to the step that produced it) and reused later (e.g. the monthly step for
PRCP).

Layers, following the dbt convention:
  - staging/ (stg_): 1:1 with the source, row-level cleaning only (casts, renames,
    filters, unit conversion). No GROUP BY.
  - intermediate/ (int_): middle steps, not queried directly.
  - marts/ (fct_ / dim_): final tables people query. fct_ = measurements,
    dim_ = descriptive entities (e.g. stations).
Aggregation is business logic, so it starts in intermediate, never in staging.

Models are named by their GRAIN — the columns that make a row unique:
  - int_station_monthly: one row = station + month
  - int_station_yearly_validity: one row = station + year
  - fct_station_yearly: one row = station + year, valid years only
Pipeline:
  stg_observations -> int_station_monthly -> int_station_yearly_validity
  -> fct_station_yearly

**Unit conversion in staging (tenths -> real units)**
GHCN stores TMAX/TMIN in tenths of a degree C and PRCP in tenths of a mm; SNOW and
SNWD are in whole mm. The first monthly averages came out as ~323 — i.e. 32.3C.

Decided: convert in stg_observations, so every downstream model gets real units
and none has to REMEMBER to divide by 10 (same "fix it once upstream" reasoning as
the q_flag filter). Implemented with CASE: TMAX/TMIN/PRCP divided by 10.0, other
elements left as is — a blanket /10 would corrupt SNOW/SNWD.
Trap: `value::integer / 10` is integer division in Postgres (323 / 10 = 32, the
decimal is lost). Dividing by 10.0 makes the result numeric (32.3).
After this change, `value` in stg_observations is in C (temperatures) and mm (PRCP).

**int_station_monthly**
TMAX only, 1990–2025. Per station-month: observed days, days_in_month,
missing_days, and tmax_avg (monthly mean, rounded to 2 decimals). month is cast to
date (date_trunc returns a timestamp).
Trap: after adding ::date to month, `GROUP BY 1` grouped by
date_trunc(...)::date while days_in_month used date_trunc(...) without the cast —
Postgres treats those as different expressions and errors ("obs_date must appear
in the GROUP BY clause"). Fixed by grouping on the expression itself,
date_trunc('month', obs_date); both SELECT columns are built from it.

Current-year cutoff: first written as a hard-coded `obs_date < '2026-01-01'`,
which would exclude 2026 forever once 2027 arrives. Replaced with
`obs_date < date_trunc('year', current_date)` — always "before January 1st of the
year the model runs". Verified: fct_station_yearly still 12,012 rows (same result
in 2026, as expected).

**int_station_yearly_validity**
Per station-year: valid_months (COUNT(*) FILTER (WHERE missing_days <= 5)) and the
yearly tmax_avg = AVG of the monthly averages, so every month weighs equally
regardless of its number of days observed.
Put the yearly average here rather than JOINing the two intermediate models in
the mart: both values share the same grain (station + year) and the same GROUP BY,
so one model is simpler. Trade-off: the name now under-describes the model
(int_station_yearly would fit) — rename left open.
The average here also includes invalid months; that's harmless because the mart
drops every year with fewer than 12 valid months.

**fct_station_yearly — first mart**
`SELECT year, station_id, tmax_avg ... WHERE valid_months = 12`. No GROUP BY (input
is already one row per station-year) and no ORDER BY (a view doesn't keep order;
whoever queries sorts).
Result: 12,012 of 17,303 station-years (69.4%) — matches the ~70% pass rate
measured on 2026-10-17, so the dbt implementation reproduces the ad-hoc analysis.

**Tooling notes**
  - The editor's SQL formatter rewrote `{{` as `{ {`, which breaks Jinja. Fix:
    disable format-on-save for .sql, or use a dbt-aware extension.
  - git push failed: GitHub doesn't accept passwords for git operations. Fix: the
    GitHub CLI (`gh auth login`, HTTPS, browser login), which configures git's
    credentials.

## 2026-10-26

**Warming measured as anomalies against a fixed 1991–2020 baseline**
Looked up how the domain measures warming before building. Two standard tools:
  1. Anomaly = a station's yearly value minus its own "normal" (its average over a
     reference period). Needed because stations can't be averaged directly — a
     34C Australian station and a 5C Canadian one would mix climate with location.
     Anomalies put every station on the same scale ("+0.8 = 0.8C warmer than usual
     for that station").
  2. Trend = slope of a straight line through the anomalies, reported in C per
     decade (how NOAA and the IPCC report it). Next step.

Baseline: the fixed WMO standard period 1991–2020, not all available years.
  - Stability: a baseline over "all years" changes every time a new year is
    loaded, silently shifting every anomaly ever computed. A fixed period never
    moves.
  - Comparability: 1991–2020 is the official WMO normal, so results line up with
    published figures.

**A station's normal needs at least 24 of 30 baseline years (WMO 80% rule)**
First measurement without a rule showed normals built from as little as 1 year —
one unusually hot year would become that station's "normal". Adopted the WMO
criterion: data for at least 80% of the years in the period (24 of 30), no extra
consecutive-years criterion. Implemented with HAVING COUNT(*) >= 24 (HAVING, not
WHERE — it filters groups, so it must come after GROUP BY).
Known difference from WMO: WMO builds the annual normal from 12 monthly normals,
not from yearly values. Ours averages complete years only (all 12 months valid),
which gives nearly the same result and is simpler.
Source: WMO Guidelines on the Calculation of Climate Normals (WMO-No. 1203),
sec. 4.4.2.

Result: 244 of 491 stations (50%) have a valid normal.

**Coverage is uneven by country — investigated, accepted, reported per country**
Stations with a valid normal: GM 71, SP 68, FR 40, AS 34, US 24, CA 5, JA 2.
An all-station average would be ~75% Europe, and Japan/Canada have too few
stations for a trustworthy trend.

Investigated where Japan loses its stations before accepting it:
  - The Japanese stations exist in fct_station_yearly but with only 1–21 valid
    baseline years — so the cut happens at the MONTHLY completeness rule; the
    24-year rule only finishes it.
  - Example JA000047412: 1991–2013 months fail by just 6–8 missing days (one such
    month discards the whole year); from Oct 2013 the TMAX record nearly stops
    (1–2 observations per month).
  - Ruled out a pipeline cause: TMAX rows for that station in 2014 = 5 in raw and
    5 in stg_observations. Nothing is lost in loading or staging — NOAA's file is
    thin at the source.

Options considered:
  1. Accept, report trends per country, state the coverage gap openly — CHOSEN.
  2. Relax the rules for thin countries — rejected: breaks the WMO standard just
     adopted and makes countries incomparable.
  3. Rebuild the roster with completeness in mind (selection only checked that
     records start by 1990 and end by 2025, never the gaps between) — deferred:
     means changing the frozen roster and reloading.

**int_station_normals and fct_station_anomalies**
  - int_station_normals: one row per station — normal_temp (rounded to 2 dp),
    baseline_years. 1991–2020, HAVING >= 24. Reads from fct_station_yearly.
  - fct_station_anomalies: one row per station-year — station_id, year, tmax_avg,
    normal_temp, anomaly = tmax_avg - normal_temp. INNER JOIN on station_id only
    (normals have no year; every year of a station uses the same normal). INNER
    because a station without a normal can't have an anomaly. Columns listed
    explicitly instead of fsy.* so an upstream column change can't silently
    alter the mart.
  - Sanity check: mean anomaly over 1991–2020 = -0.0001 — ~0 by construction
    (each station is measured against its own 1991–2020 average); the residue is
    from rounding normals to 2 dp. Confirms the join and the math.

**Tooling notes**
  - Formatter kept rewriting `{{` as `{ {`. Fix: VS Code user settings,
    "[sql]": { "editor.formatOnSave": false }.
  - psql only runs a statement at `;` — typing `q` at a `-#` prompt just adds to
    the unfinished buffer. Clear with `\r`.

## 2026-10-27

**Warming trend = slope of the yearly country anomaly, in C per decade**
Two levels of aggregation, because a slope needs many points:
  1. Per country per year: average anomaly of that country's stations (also the
     series a dashboard will chart).
  2. Per country: regr_slope(avg_anomaly, year) over those ~36 yearly points
     (least-squares straight line), x 10 to turn C/year into C/decade.
Postgres can't nest one aggregate inside another in the same query, so step 1
is a CTE. The year must be a number for regr_slope: EXTRACT(year FROM year).

Why a slope and not a comparison of two years: year-to-year noise is +-1-2C
(Germany: 1996 and 2010 cold, 2014-15 record warm). Picking endpoints gives any
answer you want — 1996 vs 2014 looks like +3.4C, 1990 vs 2013 looks like cooling.
A fitted line uses every year and isn't driven by one extreme.

Result, TMAX 1990–2025 (C per decade): GM +0.56, FR +0.51, SP +0.47, AS +0.38,
US +0.16; CA +0.41 and JA +0.24 shown but not reportable (see below). Germany
+0.56/decade over 3.6 decades is ~+2C since 1990. Europe leading is consistent
with WMO/Copernicus reporting Europe as the fastest-warming continent.
Caveat when presenting: these are daily HIGHS (TMAX); published figures usually
use mean temperature, so they won't match exactly.

**A country's trend is reportable only with >= 10 stations — flagged, not
filtered**
Looked for a domain standard: there isn't one (no WMO-style rule like the 24/30
years). The literature instead says sampling error falls roughly with 1/N, that
spatial coverage matters as much as count (professional datasets grid and
area-weight stations), and that trends are reported with an uncertainty range
rather than a station cutoff.
Chose a simple cutoff anyway: stations with a valid normal are GM 71, SP 68,
FR 40, AS 34, US 24 | CA 5, JA 2 — a large natural gap between 24 and 5. Any
cutoff from 6 to 24 gives the identical result, so the exact value doesn't drive
the outcome; 10 sits clearly inside the gap. Showing an uncertainty range per
slope (the domain's way) is left open.
Flag vs filter: kept all 7 countries with is_reportable instead of dropping CA
and JA. Filtering would make them silently disappear; the flag lets the
dashboard state "Japan: insufficient data (2 stations)" — which is what the
2026-10-26 decision ("state the coverage gap openly") requires. It also keeps
the threshold changeable without losing rows.

**fct_country_trends (mart)**
One row per country: slope_c_per_decade, avg_stations (average per year), years,
station_dist_count, is_reportable.
  - CTE country_year: country + year -> avg anomaly (the slope input).
  - CTE stations_per_country: country -> COUNT(DISTINCT station_id). Needed as a
    separate CTE because country_year is already split by year, so it can't count
    stations across years; DISTINCT so a station isn't counted once per year.
  - JOIN on country; station_dist_count goes into the GROUP BY (one value per
    country, but Postgres still requires it).
Verified: slopes match the ad-hoc query; station counts match int_station_normals.

**Metrics live in dbt, not in the BI tool**
Tableau could compute slopes itself. Kept the logic in dbt: (1) one source of
truth — the slope and the >= 10 rule are definitions, versioned and reviewable in
Git, not hidden in a workbook that can't be diffed; (2) every consumer gets the
same numbers; (3) the dashboard stays a thin display layer. Tableau's own trend
line is fine as a visual; the reported numbers come from the model.

**Materialization: int_station_monthly as a table**
Querying the marts had become slow enough to look hung: every model was a view,
so each query recomputed the whole chain from ~26M staging rows.
View = stored query, computed at every read (always fresh, slow). Table = result
computed once at `dbt run` and stored (fast reads, a snapshot until the next
run). Snapshot is fine here: the pipeline already loads then rebuilds.
Only one model needed to change: int_station_monthly is where 26M rows collapse
to ~200k (about 130x). As a table, everything downstream starts from ~200k ready
rows. Set with {{ config(materialized='table') }} at the top of the model.
Result: SELECT * FROM fct_country_trends went to 0.64 s. The rest stays views.
Refresh is then an orchestration concern: ingestion -> dbt run -> dbt test, in
that order (Airflow later), so tables are never rebuilt from a half-loaded raw.

**Dashboard plan: three charts, three messages**
Decided what a viewer should understand in 30 seconds before opening Tableau:
  1. "All countries are warming" — line chart: year vs average anomaly, one line
     per country.
  2. "Which country warms fastest" — bar chart of slope_c_per_decade.
  3. "Where data is missing" — CA and JA shown greyed with "insufficient
     stations" (from is_reportable).
Started with chart 1.

**fct_country_yearly_anomalies — the country-year series as its own model**
The line chart needs one row per country + year. That data existed only as a
CTE inside fct_country_trends, and a CTE can't be exported.
Rejected exporting fct_station_anomalies and letting Tableau average it: the
chart's numbers would then be defined in Tableau while the slopes come from dbt
— two definitions of the same data that can drift apart (Tableau also defaults
to SUM, not AVG). Same principle as "metrics live in dbt".
Done: the CTE became fct_country_yearly_anomalies (country, year as integer,
avg_anomaly, station_count). fct_country_trends now reads from it instead of
keeping its own copy:
  fct_station_anomalies -> fct_country_yearly_anomalies -> fct_country_trends
avg_anomaly is NOT rounded here, because the slope is computed from it
(rounding before a calculation is the open "rounding too early" issue); the
dashboard rounds for display. Year cast ::integer so Tableau doesn't show
"2,016.00". Verified: slopes after the refactor are identical to before.

**CSV export for Tableau, kept out of Git**
Tableau Public can't connect to the local Postgres, so the marts go in as CSV:
  \copy (SELECT * FROM analytics.fct_country_yearly_anomalies)
    TO 'dashboard/data/country_yearly_anomalies.csv' WITH CSV HEADER
\copy writes on the client machine; the path is relative to where psql started
(run from the repo root). Files go to a dedicated dashboard/data/ folder.
dashboard/data/ is in .gitignore: the CSVs are generated and recreatable with one
command, so Git keeps the code that makes them (dbt models + export command), not
the outputs — generated files go stale and clutter history.
Loaded into Tableau Public: 245 rows (5 countries x 36 years + CA 35 + JA 30).

**Country codes are FIPS, not ISO — real names needed before charting**
Tableau auto-assigned the country column a geographic role, assuming ISO codes.
GHCN uses FIPS codes, which differ: in ISO, AS = American Samoa (not
Australia), GM = Gambia (not Germany), and JA / SP aren't valid codes at all. Left
as is, any map would place "Germany" in Africa.
Decided to fix it in the data, not patch it in Tableau (switching the role off
would only hide the problem for this one workbook).
Source: NOAA's ghcnd-countries.txt in the same bucket — "AS Australia": code in
the first 2 characters, a space, then the name. Some names have trailing spaces
(need strip) and some contain commas ("Bahamas, The").
Options: (1) ingest it like ghcnd-stations.txt (Python download -> raw table ->
stg_countries); (2) a dbt seed (small CSV in the repo, loaded by `dbt seed`,
could also carry ISO codes). CHOSE (1): same pattern as stations, and the names
come from NOAA's own file rather than a hand-maintained one.

## 2026-10-29

**Country names: ingest NOAA's ghcnd-countries.txt, all 219 countries**
Why: the marts carried FIPS codes, and Tableau read them as ISO (GM = Gambia,
AS = American Samoa). Fixed in the data rather than in Tableau (see 2026-10-27).
Load ALL countries, not only the 7 in the roster:
  - it's a lookup table, not analysed data — 219 rows cost nothing, and the dbt
    join picks only the codes it needs;
  - filtering to the roster would couple it to the roster: add a country and you'd
    have to REMEMBER to reload countries — the same remember-to-do-X pattern that
    caused the roster drift. raw.stations is filtered because it IS the roster;
    countries aren't.

**raw.countries + fetch_countries.py**
Table: raw.countries (fips_code text PRIMARY KEY, country_name text).
  - Named fips_code, not code, so the FIPS-vs-ISO trap stays visible in the schema.
  - text, not VARCHAR(2): raw accepts whatever the source sends (a 3-char code
    would load instead of failing) and staging decides; consistent with the other
    raw tables. The PK also makes fips_code NOT NULL and enables the upsert.
fetch_countries.py — same 3-step pattern as fetch_stations.py:
  1. download_countries_meta_data(): GET ghcnd-countries.txt, splitlines.
  2. parse_countries_meta_data(): code = line[0:2]; name = line[3:].strip()
     (index 2 is the separating space; names have trailing spaces). `if line:`
     skips empty lines, which would otherwise insert a ('', '') country. No roster
     filter.
  3. load_countries_metadata(rows): execute_values upsert,
     ON CONFLICT (fips_code) DO UPDATE SET country_name = EXCLUDED.country_name.
     EXCLUDED = the row that was blocked by the conflict, so a re-run updates a
     renamed country instead of erroring or duplicating — idempotent.
Wired in as run_countries_pipeline() in ingestion_pipeline_run.py.
Verified: 219 countries loaded; AS = Australia, GM = Germany, JA = Japan,
SP = Spain.

**stg_countries and country names in the marts**
stg_countries: pass-through of raw.countries (raw is already clean); countries
added to _sources.yml.
Joined once, in fct_country_yearly_anomalies; fct_country_trends inherits the
names because it reads from that model.
Kept BOTH country_code (for joins) and country_name (for display). Replacing the
code with the name would have broken fct_country_trends: its station-count CTE
still produces FIPS codes, and GM != Germany would join to 0 rows. country_name
also had to go into GROUP BY (Postgres rejects a selected column that isn't
grouped).
Verified: all 7 countries matched (an inner join would have dropped any
unmatched code) and the slopes are unchanged.

**CSV export runs through psql -c**
`\copy` is a psql command, not a shell one — typed straight into zsh it fails
("number expected"). Run from the repo root as:
  psql climate -c "\copy (SELECT * FROM analytics.fct_country_trends) TO
    'dashboard/data/country_trends.csv' WITH CSV HEADER"
Exported country_yearly_anomalies.csv (245 rows) and country_trends.csv (7 rows,
for chart 2).

**Chart 1: "Every country's daily highs are rising" — small multiples + trends**
How it got there:
  - SUM trap: Tableau aggregates measures by default. With no country split,
    SUM(avg_anomaly) added the 7 countries together (axis -6..+4 — meaningless).
    Putting country_name on Color gave one line per country; each line has one
    row per year, so SUM of one value = the value.
  - Spaghetti: 7 noisy overlapping lines hid the message. Added linear trend lines
    (Analytics -> Trend Line). Tableau's linear trend is the same least-squares
    fit as regr_slope, so the visual matches the dbt numbers.
  - Still unreadable, so small multiples: country_name moved to Rows, one panel
    per country, nothing overlaps.
  - Readable for a viewer, not just for me: the title states the conclusion; a
    subtitle explains how to read it ("0 = each country's 1991–2020 average. Above
    0 = warmer than usual. Dashed line = trend"); y-axis renamed "°C vs normal";
    Fit = Entire View so no panel needs scrolling.
  - Canada and Japan removed from this chart (not reportable: 5 and 2 stations).
    To keep the 2026-10-26 "state the gap openly" decision, the exclusion should
    be stated on the chart itself (see Open).

**Tableau workbook in the repo**
Saved locally as tableau/climate_dashboard.twb (renamed from Book1.twb on
2026-11-08). The .twb is the dashboard's definition (XML, no data), so it is
versioned like code; the CSVs it reads stay gitignored as generated outputs.
*.twbr added to .gitignore — a temporary lock file Tableau creates while a
workbook is open.

## 2026-11-08

**Chart 1 finished**
Added the footnote "* Canada and Japan not shown: too few stations for a
reliable trend" (keeps the 2026-10-26 "state the gap openly" decision on the
chart itself), fixed the x-axis to 1990–2025, hid the country_name field label.
Workbook renamed Book1.twb -> tableau/climate_dashboard.twb.

**Daily mode for observations: re-download everything, write only the last 90 days**
Problem found while designing the Airflow schedule: run_observations_pipeline
skips every station already marked 'success' in the manifest. After the backfill
that is all 491, so a scheduled run would show green and load NOTHING — new days
from NOAA would never arrive. The manifest was built for resuming a backfill, not
for refreshing.
What can't be avoided: the by_station file always holds a station's full history,
so a refresh must download the whole file again (there is no "new days only"
file). What can be controlled: what gets WRITTEN. Re-upserting ~52M rows daily
would be slow and leave a dead row per DO UPDATE (MVCC).
Decision — a trailing window:
  - WINDOW_DAYS = 90 (constant at the top of fetch_observations.py, with its
    reason): NOAA revises values 45–60 days after a month ends, 90 covers it.
  - The filter lives in SQL, not Python: COPY the whole file into the temp
    staging table (cheap), then the INSERT ... SELECT gets
    WHERE to_date(obs_date,'YYYYMMDD') >= current_date - interval '90 days'.
    SQL does date math natively; in Python it would mean parsing every line.
  - load_observations(text, daily=False): Python builds the WHERE as a string
    (empty for backfill) and inserts it into ONE query via an f-string. A first
    version duplicated the whole upsert in an if/else — rejected: any later
    change to the upsert would have to be made twice (remember-to-do-X again).
    (It also had the two branches swapped: daily got no filter, backfill got it.)
    `daily` itself never reaches Postgres — it only decides which SQL text is sent.
  - run_observations_pipeline(daily=False):
      * the is_loaded skip applies only to backfill;
      * daily passes daily=True to the loader;
      * "0 rows = failed" applies only to backfill (a whole history can't be
        empty). In daily mode 0 rows is legitimate — a station with no reports
        in the last 90 days (e.g. the Japanese stations whose TMAX record
        stopped in 2013). Marking it failed would be a daily false alarm.
  - Side effect, accepted: in daily mode the manifest's row_count is overwritten
    with the daily count, so it means "last run", not "backfill size".
Verified on GM000010147: daily load = 208 rows; run again = 208 again, and the
table count for that station's last 90 days stayed 208 (not 416) — idempotent.

## 2026-11-14

**Airflow: own venv, local standalone**
  - Installed Airflow 3.3.2 in its OWN venv (~/airflow-venv), not the project
    .venv. Airflow pins hundreds of package versions; mixing it with dbt in one
    environment is a common source of conflicts. Installed with Airflow's
    constraints file (its tested list of exact versions) for Python 3.11.
  - `airflow standalone` for local use: sets up Airflow's metadata DB, creates
    the admin user, runs all components. AIRFLOW_HOME = ~/airflow (config, DB,
    logs) — outside the repo.
  - Airflow is a server, not a script: it runs until stopped (Ctrl+C); the
    dag-processor scans the DAG folder every few seconds, runs each file, and
    saves the DAG's structure to Airflow's DB; the UI only reads that DB.

**The DAG lives in the repo (dags/), not in ~/airflow/dags**
The DAG is the definition of how the pipeline runs — code, like the loaders. In
~/airflow it would have no Git history, wouldn't be on GitHub, and would vanish
with the laptop. Airflow is pointed at the repo folder via
AIRFLOW__CORE__DAGS_FOLDER (any setting can be overridden with an
AIRFLOW__<SECTION>__<KEY> environment variable); example DAGs turned off with
AIRFLOW__CORE__LOAD_EXAMPLES=False.

**DAG climate_daily: load_observations >> dbt_run >> dbt_test**
What goes on the daily list — and what doesn't:
  - load_observations: run_observations_pipeline(daily=True).
  - dbt_run: rebuilds the models; must come AFTER the load, or the
    int_station_monthly table keeps yesterday's numbers.
  - dbt_test: checks what was just built, so it comes after dbt_run.
  - NOT daily: run_stations_pipeline. It calls select_stations(), which
    recomputes the roster from NOAA's LIVE inventory — scheduling it would let
    the 491 drift by itself, the exact problem the frozen roster prevents. The
    daily load reads the frozen list via get_roster(). Stations stays a
    deliberate, manual act (also needed to build the roster from scratch).
  - NOT daily: run_countries_pipeline — names don't change.
Each task is a BashOperator running the same command as by hand, calling the
PROJECT venv's binaries directly (.venv/bin/python, ../.venv/bin/dbt) — Airflow's
own venv doesn't have psycopg2 or dbt, and full paths avoid `source activate`.
`&&` so the command doesn't run if the cd failed.
schedule="@daily" (midnight UTC = 02:00 local), catchup=False (don't replay the
days since start_date).

**First runs — three bugs, three fixes**
  1. Tasks ran in PARALLEL: dbt_run and dbt_test started the same second as the
     load, so dbt rebuilt before the new data arrived. Cause: the saved file had
     `task = BashOperator(...),` — a trailing comma after the call makes a tuple —
     and no `>>` line, so Airflow saw 3 independent tasks. Fixed the commas and
     added load_observations >> dbt_run >> dbt_test.
  2. Two runs loading at once: switching the DAG on made Airflow create the
     scheduled run that was due, while a manual run was also triggered — both
     upserting the same rows (double work, possible lock waits/deadlocks). Fix:
     max_active_runs=1, so a run waits for the previous one to finish.
  3. No progress in the task log for minutes: Python buffers print output when
     it isn't writing to a terminal and flushes it at exit. Fix: `python -u`
     (unbuffered), so "loaded <station>: N rows (i/491)" streams live.
Observed: ~1 station per second, so a full daily load takes ~9 minutes.

## 2026-11-22

**First full Airflow run: all green (2026-11-14)**
Manual run after the fixes: load_observations 10 min 13 s (491 stations, ~1 s
each) -> dbt_run 18 s -> dbt_test 3 s, in order. The DAG was then paused so it
doesn't run unattended until wanted; unpausing starts one run for the latest
missed day (catchup=False means only one, not one per missed day).

**start_airflow.sh: Airflow settings live in the repo**
The DAGS_FOLDER / LOAD_EXAMPLES overrides existed only as `export`s in one
terminal tab — close it and Airflow forgets the repo's dags/ folder. Options:
~/.zshrc (every terminal, but outside the repo), ~/airflow/airflow.cfg (outside the
repo), or a start script in the repo. Chose the script: it's in Git, so anyone who
clones the repo starts Airflow the same way, and it documents how to run it.
The script is the same commands as by hand: activate ~/airflow-venv, export the
two settings, `airflow standalone`.
Portability: the DAGs path is not hard-coded to this Mac. The script finds its own
folder with REPO="$(cd "$(dirname "$0")" && pwd)" — $0 is the script's path as
typed (bash sets it automatically), dirname drops the file name, cd + pwd turn it
into a full path — and uses $REPO/dags. `chmod +x` marks it runnable (Git stores
that, mode 100755).
`airflow standalone` warns it's for development only: it bundles every component
in one process with a built-in database. Right for a local portfolio; production
runs the components separately on a real database.

**dbt tests on the dashboard marts (16 tests)**
dbt_test used to run 0 tests, so it always passed. A dbt test is a rule turned into
a query that returns the rows BREAKING it: 0 rows = pass. Tests live in
models/marts/_marts.yml; the model a test belongs to is decided by YAML
indentation (test under column under model).
  - not_null on the keys and on every value the dashboard depends on.
  - unique on the grain. The built-in unique checks one column, so composite grains
    are tested as one glued value: column_name: "station_id || '-' || year"
    (fct_station_yearly), "country_code || '-' || year"
    (fct_country_yearly_anomalies); country_code alone for fct_country_trends.
  - relationships on fct_station_yearly.station_id -> stg_stations.station_id:
    every station in the final table must exist in the roster.
Why relationships and not "row counts match": the marts filter on purpose (the
completeness rule drops ~30% of station-years), so counts SHOULD differ. A filter
can only remove rows, never invent them — so the right check is "nothing appears
that shouldn't" (a subset check), not equality. It would catch leaked stations
like the October orphans.
Result: 16 tests, all pass, ~2 s. They run in Airflow after every dbt_run.
Considered and deferred: an invariant test that the average anomaly over 1991–2020
is ~0 (true by construction — anomalies are differences from each station's own
1991–2020 average, so they cancel out; a non-zero result would mean a broken join
or normals built from different data). Kept out until it can be explained with
confidence.

## 2026-11-24 / 2026-11-25

**Chart 2: warming per decade, by country (bar chart)**
One bar per country (country_name), length = slope_c_per_decade, straight from
fct_country_trends — Tableau only displays it.
  - Color by is_reportable: CA and JA in grey, the rest in one accent color.
  - Sorted fastest to slowest; value labels on the bars (2 decimals).
  - Axis renamed "Warming (°C per decade)" — viewers don't know "slope".
  - Title kept neutral: "Warming per decade, by country (1990–2025)". A title
    naming countries ("Germany fastest...") was rejected — a data refresh could
    change the ranking and silently make the title wrong.
  - Separate Tableau data source (country_trends.csv). Dropping a second CSV into
    an existing data source would JOIN the two tables and break chart 1.
Plausibility check: the European slopes (FR 0.51, SP 0.47, GM 0.56 °C/decade)
match WMO/Copernicus's ~+0.5 °C per decade for Europe over 1991–2021. US 0.16 is
the least certain reportable number (24 stations; daily highs, not means).

**Chart 3: data coverage — stations selected vs usable**
Shows WHY Canada and Japan are grey: per country, stations in the roster vs
stations with a valid 1991–2020 normal, with a dashed reference line at the
10-station cutoff.
  - Needed a new metric: roster_station_count. Added in dbt, not Tableau
    (metrics live in dbt): a second CTE in fct_country_trends counting
    stg_stations per country, joined on country_code. Roster: 75 each except
    CA 48 and FR 68 (NOAA didn't have 75 qualifying stations there) = 491.
  - Both measures on one shared axis (Measure Values), colored by Measure Names.
    Colors chosen so meaning carries across charts: Selected = light grey
    (background), Usable = the accent color (the data that counts).
  - Tableau re-reads a CSV's columns only when the table is re-added: after a new
    column was inserted mid-file, Refresh failed ("unknown column") until the
    table was removed and dragged back.

**Dashboard: one page, published to Tableau Public**
Layout as a short story: headline numbers on top (warming per decade), then the
evidence (anomalies over time) and the honesty footnote (coverage) side by side.
Title "Warming Trends: 1990–2025"; footer credits the source and the pipeline
(NOAA GHCN-Daily · Python → Postgres → dbt → Airflow · GitHub link), so a
viewer can find the pipeline behind the graph.
  - Size set to FIXED: with Automatic, the browser resized the page — bars got
    squashed, labels vanished and "United States" was cut off.
  - Published as "Warming Trends 1990–2025", with a short description and the
    GitHub repo as the external link. Republishing under the same name overwrites
    it and keeps the URL.
Design: a fuller redesign (dark theme, headline numbers, "warming stripes") was
considered and deferred — for a Data Engineer portfolio the dashboard's job is to
prove the pipeline produces correct, honest output; the pipeline, tests and
orchestration carry more weight. The workbook stays in the repo, so a redesign
can be republished to the same link later.

**Next major piece: a pipeline "ops agent" (planned, not built)**
An LLM agent as the last task of the Airflow DAG:
  load_observations >> dbt_run >> dbt_test >> ops_agent
  - v1, daily report: tools to query Postgres (row counts, 0-row stations), read
    dbt's test results and the Airflow log; it decides which to call and writes a
    short report of what happened and what looks unusual.
  - v2, failure triage: when a task fails, investigate the error and the failing
    rows and explain the likely cause.
Chosen over "ask the data" (text-to-SQL): it solves a real pipeline problem
(someone has to read logs every morning) and shows orchestration on two levels —
Airflow orchestrates the pipeline, the agent orchestrates its own tool calls.
Design constraints to own: which tools it gets, read-only database access, and
what happens when it's wrong.

## 2026-11-25 (agent design)

**Ops agent v1: what the morning report must say**
Designed from the output backwards (an agent can only report what its tools can
read). The report, delivered after every nightly run:
  1. which Airflow task failed, if any;
  2. dbt test results — which test failed, on what;
  3. volume — rows loaded, stations processed, stations that returned 0 rows,
     download failures — compared with what's normal;
  4. what to do about it (a report to act on, not just a status).
Volume is the crucial part: it catches SILENT failures. In daily mode 0 rows is
not an error, so if NOAA's files stopped updating, every task would stay green
while hundreds of stations load nothing. Same habit as checking row counts per
period after a load.
Delivery: a Telegram bot — instant on the phone, free, no workspace to set up
(Slack would need one; email was the other option).

**Tools: three read-only, one narrow action**
  - get_task_states(): Airflow task states of the run (Airflow's API).
  - get_dbt_test_results(): climate_dbt/target/run_results.json — dbt writes the
    pass/fail of every test there after each run.
  - query_manifest(): fixed queries on meta._load_manifest.
  - send_telegram(message): sends only to my chat.
Least privilege: an LLM can misread a situation, make mistakes, or be tricked by
text inside a log or error message. Read tools can at worst produce a wrong
report; act tools are kept to one, as narrow as possible. Database access through
a separate Postgres user that can only SELECT, so Postgres itself refuses writes.
Fixed queries, not free SQL (v1): safer and I know exactly what it can touch;
costs flexibility and my time, but each query is written once and reused nightly.
The query library grows human-in-the-loop: when the agent can't answer something
it says so, I write and review a new query, and add it. v2 (triage) may allow
free SQL only behind guards (read-only user, time limit, row limit).
The agent does NOT stop or pause the pipeline: that would be an act tool with
power over the pipeline. Airflow already stops a failing run's downstream tasks,
and the next night's load is safe to retry (idempotent). Any "pause after
failure" would be a deterministic Airflow rule, not an LLM's judgment — the agent
informs, I decide.

**ops_agent runs even when the pipeline fails: trigger_rule="all_done"**
DAG: load_observations >> dbt_run >> dbt_test >> ops_agent. Airflow's default
runs a task only if everything upstream succeeded — so on a failed night the agent
would be skipped (upstream_failed) and send nothing, exactly when the report
matters most. all_done = run once the upstream tasks finish, however they ended.

**LLM: Claude Agent SDK**
Needs an LLM API with tool use (the model decides which function to call). The
Claude Agent SDK runs the decide -> call tool -> read result -> repeat loop; tools
are plain Python functions. It can run on a Claude plan (drawing on the plan's
usage limits) or with an API key — rules changed several times in 2026, so the
code keeps the auth switch a one-line config change. Purchased API credits expire
one year after purchase and are non-refundable; an existing key from ~2 months
ago will be checked when it's time to run.

**Fixed query 1: last run's volume**
"Last run" = manifest rows with updated_at >= date(max(updated_at)): the nightly
run starts 00:00 UTC and takes ~10 minutes, so it sits on one UTC date (a manual
run started just before midnight would split — accepted). One row, no GROUP BY
(every column is an aggregate):
  last run date, stations_updated (count), total_rows (SUM row_count),
  zero_row_stations (count FILTER row_count = 0),
  failed_stations (count FILTER status = 'failed').
stations_updated catches a run that crashed halfway (e.g. 250 of 491 dated that
day). Named zero_row_stations, not "not updated" — those stations were processed,
they just had no new days; the agent reads column names to interpret numbers.
2026-11-14 run: 491 stations, 91,617 rows, 92 zero-row stations (~19%, stations
whose records stopped), 0 failed.

**"Normal" needs history: meta._run_history (planned)**
_load_manifest keeps only the LATEST run (each night overwrites it), so the agent
can't tell whether 92 zero-row stations is normal. Plan: a table with one row per
run (the query above, appended nightly); after a few weeks "normal" is measurable.
Who writes it — the pipeline or the agent — is open (see Open).
Tooling: DBeaver (community) connected to the local climate DB for ad-hoc queries
(localhost:5432, my OS user, no password).

## 2026-11-28 (run history + agent tools)

**meta._run_history is written by the pipeline, in a parallel branch**
The agent stays read-only, so the pipeline records its own facts. Implemented as
its own Airflow task, not as code at the end of run_observations_pipeline(): if
the load crashed at station 250, code after the loop would never run, and the
history would miss exactly the night that matters.
Placement: a task in the main chain (load >> history >> dbt_run) was rejected —
history always succeeds, so dbt_run (which only checks the task directly before
it) would run after a failed load, silently removing that protection. Instead:
  load_observations >> [dbt_run, record_run_history]
  dbt_run >> dbt_test
dbt_run still requires a successful load; record_run_history has
trigger_rule="all_done" so a crashed night is recorded too. ops_agent will wait
for both branches.

**The run history table and its SQL**
meta._run_history: run_date date PRIMARY KEY, stations_updated, total_rows
(bigint), zero_row_stations, failed_stations, recorded_at timestamptz DEFAULT
now(). Typed columns (unlike raw): this is our own bookkeeping, and the agent
compares numbers.
  - Key = run_date alone. (run_date, stations_updated) was rejected:
    stations_updated is a measurement, not an identity — a crashed run and its
    fix on the same day would become two rows. One row per day; a rerun updates
    it (ON CONFLICT (run_date) DO UPDATE ... recorded_at = now()).
  - INSERT ... SELECT from the 2026-11-25 volume query; COALESCE(SUM(row_count),
    0) because failed downloads store NULL row_count.
  - Dates computed in UTC explicitly: (updated_at AT TIME ZONE 'UTC')::date on
    both sides. DATE() of a timestamptz uses the SESSION timezone — psql (UTC) and
    DBeaver (Asia/Jerusalem) could pick different rows for the same query. The
    stored values were always correct UTC instants; only the date conversion
    depended on the client.
  - Lives in sql/record_run_history.sql, run by the task as
    `psql climate -v ON_ERROR_STOP=1 -f ...`. ON_ERROR_STOP matters: by default
    psql keeps going and exits 0 even when the SQL fails, so Airflow would show
    green on a broken query.
Verified: manual test row for 2026-11-14, then Airflow wrote 2026-11-28 by itself
(both runs all green, the second waiting its turn via max_active_runs=1).

**Finding: total_rows moves naturally (reporting lag)**
2026-11-14: 91,617 rows; 2026-11-28: 74,149 (-19%), same 491 stations and 92
zero-row stations. The 90-day window moved 14 days: complete old days left
(Aug 16–29), very recent days entered (Nov 15–28) that most stations haven't
reported yet. The window picks them up on later nights. Consequence for the
agent: "normal" must be a range learned from history, not a fixed number.
Until there are ~14 nightly rows, only hard rules apply (stations_updated = 491,
failed_stations = 0); the agent says when history is too short to judge. History
can't be backfilled (the manifest only ever held the latest run), so the DAG stays
unpaused to build it.

**Airflow keeps the Mac awake: caffeinate in start_airflow.sh**
Last line is now `caffeinate -is airflow standalone`: no idle sleep, and no system
sleep on power, only while Airflow runs. Closing the lid still sleeps the Mac.
Airflow is always started via the script (it activates ~/airflow-venv; a bare
`airflow` in the project venv is "command not found"). A stray instance can be
stopped from any terminal with `pkill -f airflow`.

**Agent tools (agent/tools.py) — four functions, each tested**
  - get_dbt_test_results(): reads climate_dbt/target/run_results.json; returns
    which command wrote it ("which"), when ("generated_at"), the total, and only
    the non-passing results (unique_id, status, failures, message). The file is
    overwritten by every dbt command — after a failed dbt_run it holds run
    results, and if dbt never ran it holds an older night's tests — so the
    agent must check which/generated_at before trusting it. Results as dicts,
    not tuples: the reader is an LLM, and labels say what each value means.
    The file is read inside the function (fresh on every call; a module-level
    read would be stale and crash the import if the file is missing). Paths built
    from __file__ (like $0 in the start script), so it works from any folder.
  - get_run_history(days=14): newest rows of meta._run_history. Parameter passed
    with %s, never an f-string — the LLM chooses `days`, and psycopg2 treats it
    strictly as a value. RealDictCursor returns labeled rows.
  - get_task_states(run_id): Airflow REST API — log in for a token
    (POST /auth/token), then GET the run's taskInstances. Returns only
    task_id + state (Airflow returns ~30 fields per task). The run id is NOT
    looked up ("latest run" would be a guess); Airflow passes it to the agent's
    command via the {{ run_id }} template when the task starts. Rehearsed by hand
    with curl first. timeout=30 and raise_for_status() on both calls, so a hung
    or refused Airflow fails clearly instead of waiting forever or raising a
    confusing KeyError. The admin password is read from Airflow's local file —
    fine for a local setup, not for a hosted one.
  - send_telegram(message): Telegram Bot API sendMessage. Bot created with
    @BotFather; token and chat id stored in .env (gitignored, never in Git).
    Takes only the text — the recipient is fixed, so the agent chooses what to
    say, never to whom. Returns "sent" only after Telegram confirms.
Module and function docstrings document each tool (the agent framework can use
them as tool descriptions).

## 2026-11-29 (first unattended night, loader fix, agent live)

**First unattended night failed — and the history caught it**
meta._run_history for 2026-11-29: 5 stations, 418 rows (normal: 491 / ~75–90k).
Airflow: load_observations failed after 32 min; dbt_run and dbt_test skipped
(upstream_failed); record_run_history ran (all_done) and recorded the 5. Both
safety designs worked: no tables rebuilt from a broken night, and the bad night
is on record.
Log pattern: station 1 at 02:08, then 15 minutes of nothing, stations 2–5 in
four seconds, 17 minutes of nothing, then an SSL handshake failure. Cause: the
MacBook's lid was closed — it slept and woke briefly every ~15 min. caffeinate
prevents idle sleep, not lid-closed sleep.

**Schedule moved to the morning: "15 5 * * *" UTC**
A laptop isn't reliably awake at night. 05:15 UTC = 07:15 Israel in winter, a
time the Mac is usually open. Kept in UTC like the rest of the project; the
trade-off is that in Israeli summer time (UTC+3) it runs at 08:15 local. The
alternative — cron in Asia/Jerusalem via start_date tz — would follow DST
automatically. start_date is only when the schedule may begin; there is no
end_date, and catchup=False means past days aren't replayed.

**Loader survives network errors; the manifest records why**
The real bug the night exposed: one station's network exception crashed the
whole loop, so 486 stations were never tried. download_station handled a bad
HTTP status (returned None) but not an exception (timeout, SSL, connection
error), which propagated up and killed the task.
Fix: try/except around the download and the decompression —
requests.RequestException (every requests network error) plus OSError/EOFError
(a truncated gzip; BadGzipFile is an OSError). Every failure now ends the same
way, and the loop records the station as failed and moves on.
download_station now returns (text, error): (text, None) on success,
(None, "status 404") or (None, "ConnectTimeout: ...") on failure. The loop saves
`error` in the manifest instead of a fixed "download failed", so a 404 (file
gone — investigate) is distinguishable from a timeout (transient — retried next
run). Tested by simulating a ConnectTimeout (monkeypatched requests.get) and by
a real download.

**The ops agent (agent/run.py) — built, tested, in the DAG**
  - Claude Agent SDK (claude-agent-sdk 0.2.189), authenticated with an
    ANTHROPIC_API_KEY in .env (chosen over the Claude-plan login: no login
    session to expire for an unattended job). Model: a small Haiku model — a
    daily report doesn't need a large one.
  - agent/run.py wraps the four functions from agent/tools.py as SDK tools
    (in-process MCP server "ops"), each with the description Claude reads.
    run_id is filled in by the code (from the command line), never by Claude,
    so it can only look at tonight's run.
  - Restrictions: allowed_tools lists only the 4 tools; tools=[] removes every
    built-in tool (no shell, no file access); max_turns=10 as a hard stop.
  - The system prompt carries the design: call all three read tools first;
    ignore ops_agent itself in the task list; the stale checks (dbt "which" must
    be "test" and generated_at today; history row 1 must be today); hard rules
    (491 stations, 0 failed); "history too short" under 14 rows; total_rows varies
    naturally; never invent numbers; a fixed report format; send exactly once.
  - Tool results reach Claude as JSON text (json.dumps(default=str) turns dates
    into strings).
  - The SDK warns that claude.ai connectors are disabled because an API key is
    set — desirable: the agent gets my 4 tools and nothing from my account.
First test, on the failed 2026-11-29 run: report correct in every fact — named
the failed task and read upstream_failed as a consequence, spotted that the dbt
results were yesterday's (stale), flagged 5 vs 491, said 3 rows is too short for
trends, and gave the right order of actions. It could not say WHY the load failed
(no log-reading tool) — that's the v2 triage gap. Cost: $0.001 per report, so the
$4.84 credit lasts years; auto-reload left off.

**DAG wiring**
  ops_agent = BashOperator: cd PROJECT && set -a && source .env && set +a &&
  .venv/bin/python -u -m agent.run '{{ run_id }}', trigger_rule="all_done".
  The run id comes from Airflow's template, written in a plain (non-f) string so
  the braces reach Airflow intact.
  load_observations >> [dbt_run, record_run_history]
  dbt_run >> dbt_test
  [dbt_test, record_run_history] >> ops_agent
Caught before it shipped: the arrow line had been typed but not saved — without
it, ops_agent would have started in parallel with the load and reported on a run
that hadn't happened.

**First fully automatic run with the agent: ✅ (2026-11-29, 07:15 local)**
load 491/491, dbt 16/16 tests, history recorded, agent report sent by itself.
The report confirmed the dbt results were today's (05:25 UTC), compared volume
with the previous runs without a false alarm (history still too short), and
said "What to do: nothing". The 5-station history row from the failed night was
overwritten by the full run (ON CONFLICT (run_date) upsert), as designed.

**Read-only Postgres role for the agent: ops_agent**
The last unkept least-privilege promise. get_run_history connected as my own
user (full rights). Now a dedicated role with exactly what the agent reads:
CREATE ROLE ops_agent LOGIN; CONNECT on the database; USAGE on schema meta;
SELECT on meta._run_history only — not even _load_manifest. Verified by trying:
SELECT on _run_history works; SELECT on raw.observations -> "permission denied
for schema raw"; DELETE on _run_history -> "permission denied". Even a tricked
agent can't write or read beyond that one table — Postgres refuses it, not the
code. Saved as sql/ops_agent_role.sql. Honest limit: the local Postgres has no
passwords, so the role limits WHAT can be done, not WHO can log in as it; on a
shared server it would get a password in .env.

**The schema is in the repo: sql/schema.sql**
CREATE TABLE statements had only ever been run by hand, so a fresh clone couldn't
recreate the database. Exported from the live database rather than retyped:
pg_dump --schema-only --no-owner --no-privileges -n raw -n meta. Definitions
only (no data); only the hand-made schemas (dbt rebuilds analytics); no owner
(my username) and no grants (the agent role has its own file). Includes every
key — notably observations_unique, which the loader's ON CONFLICT depends on.
Fresh setup order: schema.sql -> ops_agent_role.sql -> countries + stations ->
backfill -> dbt run.

**README and PIPELINE.md rewritten; requirements.txt; reference/ out of Git**
  - README: results first (warming table, WMO comparison, TMAX caveat), the
    architecture and DAG, how each layer works, the agent's least-privilege
    design and cost, repo layout, a from-scratch setup, known limitations, and a
    direct link to the Tableau Public dashboard. The old one still listed dbt and
    Airflow as "planned".
  - "How this was built": states that Claude was used as a tutor and pair
    programmer (explained concepts, laid out options, wrote parts of the code),
    and that I set the requirements, chose between options, tested against the
    real data and documented every decision. Never claim what isn't mine.
  - PIPELINE.md updated to the current loader: (text, error), per-station
    failures, backfill vs daily mode.
  - requirements.txt from pip freeze in the project venv (105 pinned packages).
    Airflow deliberately not in it — it lives in its own venv.
  - reference/ (unrelated scratch files) removed from Git with
    `git rm -r --cached` (files kept locally) and added to .gitignore.

## 2026-11-29 (evening: triage agent — agent v2)

**What it is: a second agent that explains WHY a task failed**
The ops agent could say WHAT failed (task states) but not why — on the failed
night it said "load_observations failed" with no cause. The cause was only in
the task's log. Chose a triage agent: it fills the exact gap the first real
failure exposed, and it shows agent orchestration (orchestrator -> specialist).

**Orchestration: the ops agent calls the triage agent as a tool**
  - ops agent (agent/run.py) = orchestrator: decides WHEN to ask, owns the report.
  - triage agent (agent/triage.py) = specialist: reads one task's log, returns
    three lines — Cause / Evidence (log line + time) / Fix.
  - The link is a tool of the ops agent, ask_triage(task_id), whose code runs
    the triage agent (its own query(), own system prompt, own tool) and returns
    its answer as text. The code decides what the specialist can access, not
    the model.
  - Why two agents and not one with a log tool:
    1. Least privilege per role: only the triage agent reads logs; only the ops
       agent sends messages.
    2. Separate context: the ~80 log lines stay in the triage agent; the ops
       agent receives 3 lines.
    3. Cost: triage runs only on nights with a failure; a good night costs the
       same as before.
    4. Testable alone: python -m agent.triage <run_id> <task_id> prints the
       diagnosis and sends nothing.
  - Rule in the ops prompt: call ask_triage once for EVERY task with state
    "failed" (two failed tasks = two calls). Skip "upstream_failed": those tasks
    never ran, so they have no log. Don't call it on a night with no failure.
  - Report gets a "Why" line; limit raised from 800 to 1000 characters.
  - If triage breaks (API error, timeout, no answer), ask_triage catches it and
    returns "Triage failed: ..." — the report still goes out and says the cause
    is unknown. A broken helper must never cost the whole report.
  - Triage's cost is printed separately (a separate agent's cost is not in the
    ops agent's total).

**run_id locked, task_id chosen**
run_id is a fact Airflow already knows, so the code fills it in (closure in
build_server), as in the ops agent: a model typing a long id could make a typo
(404) or read another night's log and confidently explain the wrong failure.
task_id is the real choice (which failed task to read), so it stays a parameter.

**The log tool: get_task_log(run_id, task_id) in agent/tools.py**
  - Airflow REST API: GET .../taskInstances/{task_id} for try_number, then
    .../logs/{try_number}?full_content=true with Accept: application/json, which
    returns the log as a list of structured lines.
  - Reads the LATEST attempt (try_number from Airflow), so a re-run task gives
    its newest log, not the first one.
  - Keeps timestamp, level and event per line, in order. NOT filtered by level:
    on the failed night the ERROR line only said "Task failed with exception";
    the real cause (requests.exceptions.ConnectionError ... Connection reset by
    peer) was an INFO line, because it was our script's output. Timestamps kept
    because the gaps between them were the evidence (the Mac sleeping).
  - Trimming for the agent's context: the log was 120 lines, most of them a
    traceback. Lines starting with spaces (traceback frames: '  File ...', the
    code line, '^^^^') are dropped; the exception lines themselves stay. Then the
    last 80 lines. A cut by "last N lines" alone could drop the early progress
    lines that show the gaps, because the traceback alone is ~100 lines.
  - Login moved into one helper, _airflow_token(), used by get_task_states and
    get_task_log — the login code had been copied, so a change to it would have
    needed remembering two places. The leading _ marks it as a helper, not a tool.
  - The DAG doesn't change: the ops agent is still one task and calls triage
    itself.

**Tested on the failed run of 2026-11-29 (scheduled__2026-11-29T00:00:00+00:00)**
  - Triage alone, first try: right cause (requests ConnectionError, connection
    reset by peer), right evidence line and times (last loaded station 5/491 at
    00:23:21 UTC, error at 00:40:17 UTC). Two flaws: it turned two separate
    gaps into "about 15 minutes per station", and it suggested caffeinate,
    which already runs and doesn't stop lid-closed sleep.
  - Fixed in the triage prompt: "describe gaps exactly: between which lines,
    how long; never turn separate gaps into a rate", and the caffeinate fact.
    Second try: exact gap (~17 min), no caffeinate, and it did NOT claim the
    Mac slept — correct, the log alone can't prove that. ~$0.0009 per triage.
  - Full flow (ops agent -> ask_triage -> Telegram): the report got its "Why"
    line from triage, said the reset's cause is unconfirmed, and named the gaps.
    It also flagged a conflict: triage says the load stopped at station 6, but
    the history row says 491 / 0 failed. Expected in this test — the morning's
    successful run had overwritten that date's history row and dbt results, so
    an old run_id met today's data. On a real night they match. Good sign: it
    reported the conflict instead of picking one side.
  - Report ran a little over the 1000-character limit; acceptable for Telegram
    (limit 4096).

## 2026-12-03 (dbt deadlock: threads 4 -> 1)

**A night failed on a deadlock inside dbt, with nothing changed**
dbt_run failed at 05:25 UTC on stg_countries: "deadlock detected". Process 10184
waited for AccessExclusiveLock on relation 44920; process 10185 waited for
AccessExclusiveLock on an object of class 2618 (pg_rewrite = a view's rule); each
was blocked by the other. dbt_test was upstream_failed; load, run history and the
ops agent ran. Code and config were unchanged since the last green night, so a
timing race, not a change.

**Cause: two dbt threads replacing views that share a dependent view**
  - dbt ran with 4 threads (profiles.yml), so stg_countries and stg_stations
    (no dependency between them) started in the same second.
  - dbt-postgres replaces a view like this: build <name>__dbt_tmp, rename the old
    view to <name>__dbt_backup, rename tmp into place, then DROP ... CASCADE the
    backup. The cascade also drops every view built on the old one; dbt rebuilds
    them later in the same run.
  - Both cascades reach fct_country_trends: it reads stg_stations directly and
    stg_countries through fct_country_yearly_anomalies. Each thread locked part
    of the shared chain and waited for the other, so Postgres killed one. On most
    nights one thread finishes its drop first and the run passes.
  - Ruled out: overlapping DAG runs (max_active_runs=1), and record_run_history,
    which runs in parallel with dbt_run but only writes meta._run_history (no
    AccessExclusiveLock).

**Fix: threads: 1 for the climate_dbt profile (~/.dbt/profiles.yml)**
  - The whole run is ~18 s, so 4 threads bought nothing. One thread removes the
    race instead of making it rarer.
  - Not chosen: materializing fct_country_trends as a table (fixes this graph,
    but the race comes back the next time two views share a dependent); retrying
    the task on failure (hides the race instead of removing it).
  - Rerun of the 2026-12-03 run (cleared dbt_run with downstream): dbt run
    "Concurrency: 1 threads", PASS=10; dbt test 16/16; ops agent re-reported.
  - Caveat: profiles.yml is outside the repo, so a fresh clone won't inherit
    threads: 1 (see Open).

**The triage agent missed it**
It read the failed task's log but answered that the cause wasn't in the log and
suggested checking the compiled SQL. The DETAIL lines naming both processes and
the lock were there. A deadlock means two writers collided: it is a concurrency
failure, not a SQL bug. Prompt rule to add (see Open).

---

## Open / undecided (current)

**Data quality / cleaning**
  - q_flag: DONE 2026-10-11 — flagged values dropped in stg_observations.
  - Missing-value sentinels: DONE 2026-10-17 — verified none exist.
  - Implausible values: DONE 2026-10-17 — no custom filter; NOAA QC covers it.
  - Completeness: DONE 2026-10-25 — WMO month rule implemented
    (int_station_monthly -> int_station_yearly_validity -> fct_station_yearly).
  - Rounding: monthly averages are rounded to 2 decimals before the yearly
    average. Tiny effect, but cleaner to round only in the final output.
  - WMO "no more than 3 CONSECUTIVE missing days" — the other half of the 3/5 rule.
    Deferred: needs gap detection (runs of missing dates). Add after measuring the
    simpler rule in practice.
  - PRCP completeness: precipitation TOTALS allow NO missing days (a missing day
    may be a missing storm). Needs its own rule — the TMAX rule doesn't transfer.
  - 2005 anomaly: only 421 station-years have TMAX in 2005 vs ~485 around it
    (~60 stations missing the entire year). Investigate.
  - Elements beyond TMAX/PRCP are present; marts must select explicitly.

- Change-detection skip strategy (file-level hash vs. always-pull window;
  Last-Modified already noted as weak).
- Switch print -> logging in run_observations_pipeline (prod-grade: timestamps,
  levels, log-to-file). UPDATED 2026-11-14: Airflow now captures stdout per task
  with timestamps (python -u), which covers most of it.
- Guard: download_station_inventory can return None on a failed fetch;
  select_stations would then crash on "for line in lines". Add a guard.
- Materialization: int_station_monthly is a table since 2026-10-27; the rest are
  views. Revisit if marts get slow again (e.g. marts as tables for the dashboard).
- dbt test to catch roster/data gaps loudly (e.g. no station marked success in the
  manifest with zero rows). Must run AFTER the observations load, or a legitimately
  new station would false-alarm.
- Rename int_station_yearly_validity -> int_station_yearly (it now also holds the
  yearly average).
- BI / dashboard layer. Options: Metabase (local, Docker, connects to Postgres
  directly — not shareable); Tableau Public (public link, but no live connection to
  local Postgres — needs a CSV export of the mart); Evidence (SQL + Markdown in the
  repo, deployable to a public link). Power BI Desktop ruled out: Windows only.
  Key question: does the portfolio need a public link, or are README screenshots
  enough?
  UPDATED 2026-10-27: Tableau Public (installed; chart 1 data loaded) — runs on Mac, gives a public link a
  reviewer can open, common in job postings, already studied it. Data goes in as
  a CSV export of the marts (no direct database connection). A paid
  certification judged unnecessary for a Data Engineer target; the dashboard on
  top of the dbt marts is the stronger evidence.
- Layering: int_station_normals reads from a mart (fct_station_yearly). dbt
  convention is that intermediate models don't depend on marts. Revisit (e.g.
  move the valid-year filter into an intermediate model both can use).
- Uncertainty per trend (standard error / confidence range of the slope) — the
  domain's way to show reliability; complements the >= 10 cutoff.
- Country-year averages use whichever stations are valid that year, so the
  station set varies slightly year to year. Anomalies limit the effect; check
  whether a fixed station set changes the slopes.
- Roster rebuild that checks completeness, not just start/end years (option 3 of
  2026-10-26) — deferred.
- Chart 1: CA/JA are excluded by a manual filter in Tableau, not driven by
  is_reportable — if the roster or the cutoff changes, the chart won't follow.
  Consider adding is_reportable to fct_country_yearly_anomalies and filtering on it.
- download_countries_meta_data can return None on a failed fetch; parse would
  crash on "for line in lines" (same gap as select_stations above).
- More dbt tests (16 exist on the marts since 2026-11-22): staging/source tests,
  an accepted range for values, the anomaly-baseline ~0 invariant (deferred).
- Manual "setup_reference" DAG (schedule=None: countries -> stations) so the
  roster build is documented and one click away, never automatic.
- Airflow runs only while the Mac is awake and `airflow standalone` is open — fine
  for a local portfolio; a hosted/Docker setup is a later option.
- Dashboard redesign (dark theme, headline numbers, warming stripes) — deferred,
  optional.
- Tableau Public renders the chart titles in a substitute serif font (the desktop
  font isn't web-available); set titles to a web-safe font if it matters.
- Optional next steps (project is portfolio-ready): PRCP modeling (own
  completeness rule), dashboard redesign (dark theme / warming stripes), a dbt
  lineage-graph screenshot in the README.
- Triage prompt: treat "deadlock detected" as a concurrency failure (look for
  what else ran at that second: dbt threads, parallel tasks, overlapping runs),
  not a SQL bug. It missed this on 2026-12-03.
- threads: 1 lives in ~/.dbt/profiles.yml, outside the repo. Say it in the
  README setup step, or pass --threads 1 in the DAG so it's versioned.

## Resolved (was open, now done)
- Full backfill: all 491 loaded — DONE (2026-08-27, 52.5M rows).
- Loop all 491 (fetch->parse->load) with per-station error handling — DONE
  (None guard + progress, 2026-08-27).
- Idempotency: UNIQUE (station_id, obs_date, element) + upsert — DONE (2026-08-27).
- Parser + loader — DONE (parse_station 2026-08-22; upsert loader 2026-08-27).
- raw.stations loaded from ghcnd-stations.txt (491, PK on station_id) — DONE
  (2026-08-29). Also serves as the authoritative project station list.
- Load manifest (meta._load_manifest) + wired into pipeline (skip/record) — DONE
  (2026-09-12). Also made station selection deterministic (sorted).
- dbt installed, connected, first staging models built — DONE (2026-09-25).
- Roster/data drift diagnosed and fixed by rebuilding raw.stations — DONE
  (2026-09-25).
- 0-row loads recorded as success (silent skip-forever gap) — FIXED (2026-09-25).
- dbt staging filters observations to the 491 — DONE (2026-09-25, the WHERE ...
  ref('stg_stations') clause).
- Roster made hermetic: pipeline reads the frozen roster via get_roster(), one
  source of truth — DONE (2026-10-11).
- Orphan observations removed from raw (28.7M rows, 245 stations) + stale manifest
  rows; all layers consistent at 491 — DONE (2026-10-11).
- QC-flagged values (q_flag) dropped in staging, not per mart — DONE (2026-10-11).
- Missing-value sentinels checked (none) and plausibility filter rejected (NOAA QC
  suffices) — DONE (2026-10-17).
- Completeness rule decided: month valid if <=5 days missing, year needs all 12
  valid months, current year excluded — DECIDED (2026-10-17); implemented as
  first mart (2026-10-25).
- Unit conversion (tenths -> C / mm) in staging — DONE (2026-10-25).
- Current-year cutoff made dynamic (date_trunc('year', current_date)) instead of
  hard-coded — DONE (2026-10-25).
- Station normals (1991–2020, WMO >= 24 of 30 years) — DONE (2026-10-26),
  244 stations.
- Anomalies mart fct_station_anomalies — DONE (2026-10-26), mean ~0 over baseline.
- Country coverage gap investigated: source data, not pipeline; decided to report
  per country — DONE (2026-10-26).
- Warming trend mart fct_country_trends (C/decade per country) — DONE (2026-10-27).
- Minimum stations per country: >= 10, flagged via is_reportable — DECIDED
  (2026-10-27).
- int_station_monthly materialized as a table; marts queries ~0.6 s — DONE
  (2026-10-27).
- Country-year series split into fct_country_yearly_anomalies; fct_country_trends
  reads from it — DONE (2026-10-27).
- Dashboard tool: Tableau Public; CSV export to dashboard/data/ (gitignored) —
  DONE (2026-10-27).
- Country names: raw.countries (all 219) + stg_countries, names joined into the
  marts alongside the FIPS code — DONE (2026-10-29).
- Chart 1 (small multiples with trend lines) built and saved as
  tableau/climate_dashboard.twb — DONE (2026-10-29).
- Chart 1 finishing touches (exclusion footnote, fixed axis) — DONE (2026-11-08).
- Trailing-window daily load (daily=True: re-download all, upsert last 90 days,
  0 rows ok) — DONE (2026-11-08).
- Airflow 3.3.2 installed (own venv); DAG climate_daily in the repo with
  load_observations >> dbt_run >> dbt_test, max_active_runs=1 — DONE (2026-11-14).
- First full DAG run all green (load 10 min, dbt run 18 s, dbt test 3 s) — DONE
  (2026-11-14).
- Airflow settings made permanent via start_airflow.sh in the repo — DONE
  (2026-11-22).
- dbt tests on the three dashboard marts (16: not_null, unique grain,
  relationships to stg_stations) — DONE (2026-11-22).
- Charts 2 (warming per decade) and 3 (data coverage); roster_station_count in
  fct_country_trends — DONE (2026-11-24).
- Dashboard published to Tableau Public as "Warming Trends 1990–2025" (fixed size,
  description, GitHub link) — DONE (2026-11-25).
- meta._run_history written nightly by the pipeline (parallel all_done task) —
  DONE (2026-11-28).
- Agent tools: dbt results, run history, Airflow task states, Telegram — DONE
  (2026-11-28).
- Loader survives network errors; manifest stores the failure reason — DONE
  (2026-11-29).
- Ops agent v1 built (Claude Agent SDK) and wired in as the last DAG task —
  DONE (2026-11-29).
- First fully automatic run incl. agent report: ✅ — DONE (2026-11-29).
- Read-only role ops_agent (SELECT on meta._run_history only) — DONE (2026-11-29).
- sql/schema.sql, requirements.txt, README + PIPELINE rewritten — DONE
  (2026-11-29).
- First mart fct_station_yearly built via two intermediate models; 12,012 valid
  station-years (69.4%) — DONE (2026-10-25).
- Agent v2: triage agent explains WHY a task failed (reads the task log),
  delegated from the ops agent — DONE (2026-11-29), tested on the failed run.
- dbt deadlock between parallel view rebuilds fixed with threads: 1 — DONE
  (2026-12-03).
