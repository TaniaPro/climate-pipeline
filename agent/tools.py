"""Tools for the pipeline ops agent.

Each function is one tool an agent may call. Four only READ (dbt results,
run history, Airflow task states, one task's log); one ACTS (send_telegram),
and it is kept narrow: fixed recipient, text only. The agent never writes to the database or
changes the pipeline (least privilege — see DECISIONS.md, 2026-11-25).
"""

import json
import psycopg2
from psycopg2.extras import RealDictCursor
from pathlib import Path
import requests
from urllib.parse import quote
import os

REPO = Path(__file__).resolve().parent.parent
RUN_RESULTS = REPO / "climate_dbt" / "target" / "run_results.json"
AIRFLOW = "http://localhost:8080"
PASSWORD_FILE = Path.home() / "airflow" / "simple_auth_manager_passwords.json.generated"

def get_dbt_test_results():
    """Summarize the latest dbt results file (climate_dbt/target/run_results.json).

    Returns which dbt command wrote the file ("which") and when ("generated_at"),
    the total number of results, and ONLY the results that did not pass
    (unique_id, status, failures, message). On a normal night "failed" is empty.

    The file is overwritten by every dbt command, so the caller must check
    "which" and "generated_at": if dbt_run failed, the file holds run results,
    not tests; if dbt never ran, it holds an older night's tests.
    """
    
    with open(RUN_RESULTS) as f:
        data = json.load(f)
    failed = []

    for test in data["results"]:
        if test["status"] != "pass":
            tmp = {}
            tmp["unique_id"]=test["unique_id"]
            tmp["status"]   = test["status"]
            tmp["failures"] = test["failures"]
            tmp["message"]  = test["message"]

            failed.append(tmp)

    return {
        "generated_at": data["metadata"]["generated_at"],
        "which": data["args"]["which"],
        "total": len(data["results"]),
        "failed": failed,
    }

def get_run_history(days=14):
    """Return the newest `days` rows of meta._run_history, newest first.

    One row per nightly run (written by the pipeline's record_run_history
    task): run_date, stations_updated, total_rows, zero_row_stations,
    failed_stations, recorded_at. Row 1 is the latest run; the older rows show
    what "normal" looks like. If row 1's run_date is not today, the history
    task itself did not run tonight.
    """
    conn = psycopg2.connect(dbname="climate", user="ops_agent")
    cursor = conn.cursor(cursor_factory=RealDictCursor)

    cursor.execute(
    "SELECT * FROM meta._run_history ORDER BY run_date DESC LIMIT %s",
    (days,),
    )

    rows = cursor.fetchall()
    cursor.close()
    conn.close()
    return rows

def _airflow_token():
    """Log in to Airflow's REST API and return a short-lived access token.

    Shared by every Airflow tool, so the login lives in one place. The admin
    password is read from Airflow's local file, never stored in the repo.
    The leading _ marks it as a helper, not a tool an agent can call.
    """
    with open(PASSWORD_FILE) as f:
        password = json.load(f)["admin"]

    response = requests.post(f"{AIRFLOW}/auth/token",
                             json={"username": "admin", "password": password},
                             timeout=30)
    response.raise_for_status()
    return response.json()["access_token"]

def get_task_states(run_id):
    """Return each task's state for one DAG run, via Airflow's REST API.

    run_id is given to the agent by Airflow when its task starts (templated
    {{ run_id }}), so this always describes tonight's run, never a guess.
    Two calls: log in for a token (_airflow_token), then list that run's
    task instances. Returns [{task_id, state}].
    """
    token = _airflow_token()

    url = f"{AIRFLOW}/api/v2/dags/climate_daily/dagRuns/{quote(run_id, safe='')}/taskInstances"
    response = requests.get(url, headers={"Authorization": f"Bearer {token}"},
                            timeout=30)
    response.raise_for_status()
    tasks = response.json()["task_instances"]

    result = []
    for task in tasks:
        tmp={}
        tmp["task_id"]=task["task_id"]
        tmp["state"]=task["state"]
        result.append(tmp)
    return result

def send_telegram(message):
    """Send `message` to my Telegram chat. The only tool that acts.

    Token and chat id come from .env (never in Git). The recipient is fixed:
    the agent chooses what to say, never to whom. Returns "sent" only after
    Telegram confirms; any failure raises instead.
    """
    token=os.environ["TELEGRAM_BOT_TOKEN"]
    chat_id=os.environ["TELEGRAM_CHAT_ID"]

    response = requests.post(
    f"https://api.telegram.org/bot{token}/sendMessage",
    json={"chat_id": chat_id, "text": message},
    timeout=30,
    )
    response.raise_for_status()

    return "sent"

def get_task_log(run_id, task_id, max_lines=80):
    """Return one task's log from one DAG run, trimmed for the triage agent.

    Reads the LATEST attempt (try_number comes from Airflow), so a task that
    was re-run gives its newest log, not the first one.

    Keeps timestamp, level and event of every line, in order. Lines are NOT
    filtered by level: the real cause is often an INFO line our script printed
    (e.g. requests.exceptions.ConnectionError), while the ERROR line only says
    "Task failed with exception". Timestamps stay because a gap between them
    is evidence too (e.g. the Mac sleeping mid-run).

    To fit the agent's context: drops traceback frame lines (they start with
    spaces: '  File ...', the code line, '^^^^'), keeps the exception lines
    themselves, and returns only the last `max_lines` lines.
    """
    token = _airflow_token()
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    task_url = (f"{AIRFLOW}/api/v2/dags/climate_daily/dagRuns/"
                f"{quote(run_id, safe='')}/taskInstances/{task_id}")

    # 1. Which attempt is the latest? (1, unless the task was re-run)
    response = requests.get(task_url, headers=headers, timeout=30)
    response.raise_for_status()
    try_number = response.json()["try_number"]

    # 2. That attempt's full log: a list of structured lines (dicts)
    response = requests.get(f"{task_url}/logs/{try_number}?full_content=true",
                            headers=headers, timeout=30)
    response.raise_for_status()
    lines = response.json()["content"]

    # 3. Keep 3 fields per line; skip traceback frame lines
    result = []
    for line in lines:
        event = line.get("event", "")
        if event.startswith(" "):
            continue
        tmp = {}
        tmp["timestamp"] = line.get("timestamp")
        tmp["level"] = line.get("level")
        tmp["event"] = event
        result.append(tmp)

    return result[-max_lines:]
