"""Pipeline ops agent: checks tonight's run and sends a short report to Telegram.

Run by Airflow as the last task of climate_daily:
    python -m agent.run <run_id>
Needs ANTHROPIC_API_KEY, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID in the environment.
"""
import asyncio
import json
import sys
from datetime import datetime, timezone

from claude_agent_sdk import (
    ClaudeAgentOptions,
    ResultMessage,
    create_sdk_mcp_server,
    query,
    tool,
)

from agent import tools

MODEL = "claude-haiku-5-5"   # small and cheap: enough for a daily report

SYSTEM_PROMPT = """You are the ops assistant for a nightly climate data pipeline
(Airflow DAG climate_daily: load_observations -> dbt_run -> dbt_test, plus
record_run_history in parallel). Each morning you check tonight's run and send
ONE short Telegram report to the owner, a data engineer.

How to work:
- Call get_task_states, get_dbt_test_results and get_run_history before writing.
- Ignore the task ops_agent in the task states: that is you, still running.
- Trust nothing stale. dbt results: "which" must be "test" and generated_at must
  be today (UTC), otherwise tonight's tests did not run. Run history: row 1's
  run_date must be today, otherwise the history task did not run.
- Hard rules (always apply): stations_updated must be 491; failed_stations must be 0.
- "Normal" for total_rows and zero_row_stations comes from the history. With
  fewer than 14 rows, say the history is too short to judge trends. total_rows
  naturally varies (recent days arrive late), so only flag big drops.
- Never invent numbers. Only report what the tools returned.

The report (plain text, under 800 characters):
- First line: ✅ all good / ⚠️ needs a look / ❌ failed, plus the date.
- Tasks: one line, which failed if any.
- dbt tests: passed/total, and which failed.
- Volume: stations, rows, zero-row stations, failed downloads, vs normal.
- What to do: one or two concrete actions, or "nothing" on a good night.
Send it with send_telegram exactly once, then stop."""


def as_text(result):
    """Tool results go to Claude as text; default=str turns dates into strings."""
    return {"content": [{"type": "text", "text": json.dumps(result, default=str, indent=2)}]}


def build_server(run_id):
    """Wrap the plain functions from agent/tools.py as tools Claude can call."""

    @tool("get_task_states",
          "State of every Airflow task in tonight's run (success, failed, upstream_failed, ...).",
          {})
    async def get_task_states(args):
        # run_id is fixed here, not chosen by Claude: it can only see tonight's run.
        return as_text(tools.get_task_states(run_id))

    @tool("get_dbt_test_results",
          "Latest dbt results file: which command wrote it, when, total, and the failing tests.",
          {})
    async def get_dbt_test_results(args):
        return as_text(tools.get_dbt_test_results())

    @tool("get_run_history",
          "Newest nightly run summaries, newest first: stations, rows, zero-row stations, failures.",
          {"type": "object",
           "properties": {"days": {"type": "integer", "minimum": 1, "maximum": 60}},
           "required": []})
    async def get_run_history(args):
        return as_text(tools.get_run_history(args.get("days", 14)))

    @tool("send_telegram",
          "Send the finished report to the owner's Telegram chat. Call exactly once.",
          {"message": str})
    async def send_telegram(args):
        return as_text(tools.send_telegram(args["message"]))

    return create_sdk_mcp_server(
        name="ops", version="1.0.0",
        tools=[get_task_states, get_dbt_test_results, get_run_history, send_telegram],
    )


async def main(run_id):
    today = datetime.now(timezone.utc).date().isoformat()
    options = ClaudeAgentOptions(
        model=MODEL,
        system_prompt=SYSTEM_PROMPT,
        mcp_servers={"ops": build_server(run_id)},
        allowed_tools=[
            "mcp__ops__get_task_states",
            "mcp__ops__get_dbt_test_results",
            "mcp__ops__get_run_history",
            "mcp__ops__send_telegram",
        ],
        tools=[],        # no built-in tools at all: no shell, no file access
        max_turns=10,    # a hard stop if it ever loops
    )
    prompt = f"Tonight's run id: {run_id}. Today (UTC): {today}. Check the run and send the report."

    async for message in query(prompt=prompt, options=options):
        if isinstance(message, ResultMessage):
            print(f"result: {message.subtype}, cost: ${message.total_cost_usd}")
            if message.subtype != "success":
                sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))