"""Triage agent: explains WHY a pipeline task failed.

The ops agent (agent/run.py) calls it once per failed task, through its
ask_triage tool. Orchestrator -> specialist: the ops agent decides WHEN to ask
and writes the report; the triage agent only reads one task's log and returns
a short diagnosis. It runs as a separate agent with its own context and its
own single read-only tool, so the raw log never enters the ops agent's context,
the ops agent can't read logs, and the triage agent can't send messages.

Test it alone (prints the diagnosis, sends nothing):
    python -m agent.triage <run_id> <task_id>
"""
import asyncio
import json
import sys

from claude_agent_sdk import (
    ClaudeAgentOptions,
    ResultMessage,
    create_sdk_mcp_server,
    query,
    tool,
)

from agent import tools

MODEL = "claude-haiku-5-5"   # reading one log and naming the cause: a small model is enough

SYSTEM_PROMPT = """You are the triage specialist for a nightly climate data
pipeline (Airflow DAG climate_daily, running on a MacBook at 05:15 UTC).
You get ONE failed task. Find out WHY it failed, from its log.

The tasks:
- load_observations: Python downloads NOAA GHCN-Daily files for 491 stations
  over HTTPS and upserts them into Postgres. It prints one line per station:
  "loaded <station>: N rows (i/491)".
- dbt_run: builds the dbt models in Postgres. dbt_test: runs 16 dbt data tests.
- record_run_history: psql runs a SQL file that writes one summary row.
- Airflow already runs under "caffeinate -is". It does NOT prevent sleep when
  the MacBook's lid is closed, so don't suggest caffeinate as a fix.

How to work:
- Call get_task_log once, with the task_id you were given.
- The last ERROR line ("Task failed with exception") is generic. The real cause
  is usually an earlier line: a Python exception (e.g.
  requests.exceptions.ConnectionError), a dbt FAIL/ERROR line, or a psql
  "ERROR:" line. Lines are not filtered by level, so read them all.
- Read the timestamps: a long gap between lines is evidence too (e.g. the Mac
  slept or the network dropped). Describe gaps exactly: between which lines,
  and how long. Never turn separate gaps into a rate.
- Use only what the log shows. Never invent lines, times or numbers. If the log
  doesn't show the cause, write "Cause: not found in the log".

Answer in plain text, under 400 characters, exactly these three lines:
Cause: <one sentence>
Evidence: <the key log line, shortened if long> (<time, UTC>)
Fix: <one concrete next step>"""


def build_server(run_id):
    """Wrap get_task_log from agent/tools.py as the triage agent's only tool."""

    @tool("get_task_log",
          "The failed task's log in order: timestamp, level, event per line "
          "(traceback frame lines removed, last 80 lines).",
          {"task_id": str})
    async def get_task_log(args):
        # run_id is fixed here, not chosen by Claude: it can only read tonight's run.
        lines = tools.get_task_log(run_id, args["task_id"])
        return {"content": [{"type": "text", "text": json.dumps(lines, indent=2)}]}

    return create_sdk_mcp_server(name="triage", version="1.0.0", tools=[get_task_log])


async def triage(run_id, task_id):
    """Run the triage agent on one failed task; return its diagnosis as text."""
    options = ClaudeAgentOptions(
        model=MODEL,
        system_prompt=SYSTEM_PROMPT,
        mcp_servers={"triage": build_server(run_id)},
        allowed_tools=["mcp__triage__get_task_log"],
        tools=[],       # no built-in tools: no shell, no file access
        max_turns=4,    # one log read and an answer; a hard stop if it loops
    )
    prompt = f"Failed task: {task_id}. Read its log and explain why it failed."

    diagnosis = f"Triage failed: no result for {task_id}"
    async for message in query(prompt=prompt, options=options):
        if isinstance(message, ResultMessage):
            # Its cost is NOT in the ops agent's total (separate agent), so print it.
            print(f"triage {task_id}: {message.subtype}, cost: ${message.total_cost_usd}")
            if message.subtype == "success" and message.result:
                diagnosis = message.result
            else:
                diagnosis = f"Triage failed: {message.subtype}"
    return diagnosis


if __name__ == "__main__":
    print(asyncio.run(triage(sys.argv[1], sys.argv[2])))
