import json
import psycopg2
from psycopg2.extras import RealDictCursor
from pathlib import Path
import requests
from urllib.parse import quote

REPO = Path(__file__).resolve().parent.parent
RUN_RESULTS = REPO / "climate_dbt" / "target" / "run_results.json"
AIRFLOW = "http://localhost:8080"
PASSWORD_FILE = Path.home() / "airflow" / "simple_auth_manager_passwords.json.generated"

def get_dbt_test_results():
    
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
    conn = psycopg2.connect(dbname="climate")
    cursor = conn.cursor(cursor_factory=RealDictCursor)

    cursor.execute(
    "SELECT * FROM meta._run_history ORDER BY run_date DESC LIMIT %s",
    (days,),
    )

    rows = cursor.fetchall()
    cursor.close()
    conn.close()
    return rows

def get_task_states(run_id):
    with open(PASSWORD_FILE) as f:
        password = json.load(f)["admin"]

    response = requests.post(f"{AIRFLOW}/auth/token",
                            json={"username": "admin", "password": password},
                            timeout=30)
    response.raise_for_status()
    token = response.json()["access_token"]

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