import json
import psycopg2
from psycopg2.extras import RealDictCursor
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
RUN_RESULTS = REPO / "climate_dbt" / "target" / "run_results.json"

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