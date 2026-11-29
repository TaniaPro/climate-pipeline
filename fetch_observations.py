import requests
import gzip
import psycopg2
import io

# Daily mode re-loads only the most recent days. NOAA revises values for
# 45–60 days after a month ends, so 90 days covers every revision.
WINDOW_DAYS = 90

# step 1: fetches inventory lines (all stations' coverage)
def download_station_inventory():
    # ghcnd-inventory.txt lists which elements each station records and the
    # year range of coverage. One row per station PER element, fixed-width:
    #   [0:11]  station id (first 2 chars = FIPS country code)
    #   [12:20] latitude
    #   [21:30] longitude
    #   [31:35] element (TMAX, PRCP, ...)
    #   [36:40] first year of record
    #   [41:45] last year of record
    # Used to select stations (e.g. those with both TMAX and PRCP over a
    # target year range) — not the observation data itself.
    url = "https://noaa-ghcn-pds.s3.amazonaws.com/ghcnd-inventory.txt"
    response = requests.get(url, timeout=30)

    if response.status_code == 200:
        return response.text.splitlines()
    else:
        print(f"Failed: status {response.status_code}")
        return None

# step 2: ONE-TIME roster-building tool — NOT called by the observations pipeline.
# That reads the frozen roster from raw.stations via get_roster(). This function
# computes the selection from the inventory; rebuilding the roster (truncate
# raw.stations + run_stations_pipeline) is a deliberate act that changes the
# analysis population. Changing the criteria here without rebuilding causes
# roster/data drift.
def select_stations():
    # FIPS country codes: data-rich countries across 4 continents (North America,
    # Asia, Oceania, Europe), chosen for strong warming signal and long records.
    fips_country_code = ["US", "JA", "AS", "CA", "GM", "SP", "FR"]

    # parameters
    firstyear = 1990
    lastyear = 2025
    tmax_ok = set()
    prcp_ok = set()

    lines = download_station_inventory()
    
    for line in lines:
        # ghcnd-inventory.txt is fixed-width: [0:11] station id, [31:35] element
        # (TMAX/PRCP/...), [36:40] record first year, [41:45] record last year.
        fip = line[:2]
        if fip in fips_country_code and int(line[36:40]) <= firstyear and int(line[41:45]) >= lastyear:
            element = line[31:35].strip() # check for TMAX or PRCP
            if element == 'TMAX':
                tmax_ok.add(line[:11])
            elif element == "PRCP":
                prcp_ok.add(line[:11])

    # find stations that have both TMAX and PRCP
    both = tmax_ok & prcp_ok

    station_ids = []
    per_country = {} # count stations per country

    for station in sorted(both):
        country = station[:2]

        # First station seen:
        count = per_country.get(country, 0) # country not in dict → returns 0
        if count < 75: # threshold for evenly distributed data
            station_ids.append(station)
            per_country[country] = count + 1

    return sorted(station_ids)

# step 3: fetches relevant station's observation text
# The output of this function is one giant string, e.g. "ACW00011604,19490101,TMAX,289,,,X,\nACW00011604,19490101,PRCP,0,,,X,\n..."
def download_station(station_id):
    # Fetches one station's full observation history from the NOAA GHCN-D
    # public S3 bucket (csv.gz/by_station/). The file is gzip-compressed and
    # has no header; each row is one station/date/element/value with M/Q/S
    # flags and obs-time. Decompressed in memory and returned as text, not
    # saved to disk.
    #
    # Returns (text, error): (text, None) on success, (None, reason) on any
    # failure — the caller saves the reason in the manifest's error column
    # (e.g. "status 404" vs "ConnectTimeout: ..."), records the station as
    # failed, and moves on to the next one. Two kinds of failure:
    #   - NOAA answers with an error status (e.g. 404, 503);
    #   - no proper answer at all: timeout, SSL/connection error, or a
    #     truncated file that won't decompress. These RAISE exceptions —
    #     uncaught, one bad connection would crash the whole 491-station run
    #     (it did, 2026-11-29, while the Mac was asleep).
    url = f"https://noaa-ghcn-pds.s3.amazonaws.com/csv.gz/by_station/{station_id}.csv.gz"
    try:
        response = requests.get(url, timeout=30)
        if response.status_code != 200:
            error = f"status {response.status_code}"
            print(f"Failed {station_id}: {error}")
            return None, error
        return gzip.decompress(response.content).decode(), None
    except (requests.RequestException, OSError, EOFError) as e:
        # RequestException: every requests network error (timeout, SSL, ...).
        # OSError/EOFError: a truncated gzip file (BadGzipFile is an OSError).
        error = f"{type(e).__name__}: {e}"
        print(f"Failed {station_id}: {error}")
        return None, error

# step 4: stamp each observation line with its source file (the station id)
def parse_station(text, station_id):
    # Appends source_file (the station id) to every line so COPY can load it
    # into raw.observations. Output stays CSV text — COPY splits the fields;
    # this only adds provenance. Example:
    #   ACW00011604,19490101,TMAX,289,,,X,   ->
    #   ACW00011604,19490101,TMAX,289,,,X,,ACW00011604
    result_lines = []
    for line in text.splitlines():   # split the text blob into individual lines
        if line:                     # skip blank lines (e.g. trailing newline)
            result_lines.append(line + "," + station_id)
    return "\n".join(result_lines)   # rejoin into one CSV text block


# step 5: bulk-load one station's parsed text into raw.observations via COPY
def load_observations(text, daily=False):
    conn = psycopg2.connect(dbname="climate")
    cursor = conn.cursor()

    # 1. temp staging table — same 9 columns we COPY (no loaded_at).
    #    Temp = exists only for this connection, auto-dropped after.
    cursor.execute("""
        CREATE TEMP TABLE staging (
            station_id text, obs_date text, element text, value text,
            m_flag text, q_flag text, s_flag text, obs_time text, source_file text
        )
    """)

    # 2. bulk-load the incoming text into staging (COPY can't upsert,
    #    so we land it here first).
    cursor.copy_expert(
        "COPY staging FROM STDIN WITH (FORMAT csv)",
        io.StringIO(text)
    )

    # 3. upsert staging -> raw.observations. New rows insert; rows whose
    #    (station_id, obs_date, element) already exist get their values
    #    overwritten instead of duplicated.
    #    daily=False (backfill): load every row in the file.
    #    daily=True: the file still holds the station's full history, so keep
    #    only the last WINDOW_DAYS — avoids re-upserting the whole history
    #    (and leaving a dead row per update) on every run.
    where_clause = ""
    if daily:
        where_clause = (
            "WHERE to_date(obs_date, 'YYYYMMDD') "
            f">= current_date - interval '{WINDOW_DAYS} days'"
        )

    cursor.execute(f"""
        INSERT INTO raw.observations
            (station_id, obs_date, element, value,
             m_flag, q_flag, s_flag, obs_time, source_file)
        SELECT station_id, obs_date, element, value,
               m_flag, q_flag, s_flag, obs_time, source_file
        FROM staging
        {where_clause}
        ON CONFLICT (station_id, obs_date, element)
        DO UPDATE SET
            value       = EXCLUDED.value,
            m_flag      = EXCLUDED.m_flag,
            q_flag      = EXCLUDED.q_flag,
            s_flag      = EXCLUDED.s_flag,
            obs_time    = EXCLUDED.obs_time,
            source_file = EXCLUDED.source_file
    """)
    count = cursor.rowcount
    
    conn.commit()
    cursor.close()
    conn.close()
    return count

