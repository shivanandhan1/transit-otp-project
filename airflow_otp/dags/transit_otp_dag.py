"""
Day 5/6 - Airflow DAG orchestrating the full transit OTP pipeline,
end to end: ingest, load, transform, visualize-ready output, and an
LLM-generated briefing.

Task 1 (calculate_otp): pulls the live MTA feed, matches it against the
static schedule (filtered to today's active service calendar), computes
delay/on-time for every prediction, and writes a CSV into Airflow's
shared /tmp space.

Task 2 (load_to_snowflake): reads that CSV and loads it into
TRANSIT_OTP.RAW.OTP_RESULTS using the 'snowflake_transit' Airflow
Connection (no password ever appears in this code or in logs - that's
the whole point of using a Connection instead of getpass, which would
hang forever waiting for keyboard input that never comes in a
scheduled, unattended run).

Task 3 (run_dbt): runs the dbt project (staging + mart models, plus
their tests) against the freshly-loaded raw data, so mart_otp_by_stop
reflects this run's data without a manual `dbt run` afterward.

Task 4 (generate_briefing): queries the freshly-built mart table and
sends a small summary (not raw rows) to the Claude API to produce a
short plain-English ops briefing, saved to a file. The model only ever
sees pre-calculated numbers - it doesn't query Snowflake itself,
calculate anything, or take any action.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, date, timedelta

from airflow.sdk import dag, task

# include/ is mounted into the container by Astro automatically.
# Adding it to sys.path lets us import the existing, already-tested
# logic from calculate_otp.py instead of duplicating it inline here.
sys.path.insert(0, "/usr/local/airflow/include")


@dag(
    dag_id="transit_otp_pipeline",
    schedule="*/30 * * * *",  # every 30 minutes - matches the feed's own refresh cadence
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["transit", "otp", "snowflake"],
)
def transit_otp_pipeline():

    @task
    def calculate_otp() -> str:
        """
        Runs the same logic as calculate_otp.py's __main__ block, but
        as a callable function instead of a script, and returns the
        output CSV path so the next task knows where to find it.
        """
        import calculate_otp as otp

        # calculate_otp.py defines these as bare relative filenames,
        # which worked when running the script from inside the project
        # folder directly. Inside the Airflow container, the working
        # directory is different, so we point explicitly at where
        # Astro mounts the include/ folder instead of relying on
        # whatever the current working directory happens to be.
        otp.STOP_TIMES_FILE = "/usr/local/airflow/include/stop_times.txt"
        otp.CALENDAR_FILE = "/usr/local/airflow/include/calendar.txt"

        today = date.today()
        active_services = otp.get_active_service_ids(otp.CALENDAR_FILE, today)

        feed = otp.fetch_feed(otp.FEED_URL)
        predictions_df = otp.extract_predictions(feed)

        static_df_full = otp.load_static_schedule(otp.STOP_TIMES_FILE)
        static_df = otp.filter_to_active_service(static_df_full, active_services)

        results_df = otp.match_and_calculate_delays(predictions_df, static_df)

        if results_df.empty:
            raise ValueError(
                "No predictions matched the static schedule - this run "
                "produced zero usable rows, which is a real failure, not "
                "an empty-but-valid result. Raising here so Airflow marks "
                "the task failed instead of silently loading nothing."
            )

        # Use a run-specific filename so concurrent/retried runs never
        # collide or silently overwrite each other's output.
        output_path = f"/tmp/otp_results_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
        results_df.to_csv(output_path, index=False)

        on_time_pct = results_df["on_time"].mean() * 100
        print(f"Calculated OTP for {len(results_df)} predictions, "
              f"{on_time_pct:.1f}% on-time. Saved to {output_path}")

        return output_path

    @task
    def load_to_snowflake(csv_path: str) -> None:
        """
        Loads the CSV produced by calculate_otp() into Snowflake, using
        the 'snowflake_transit' Connection's stored credentials instead
        of a password prompt.
        """
        import pandas as pd
        from snowflake.connector.pandas_tools import write_pandas
        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

        df = pd.read_csv(csv_path)
        df.columns = [c.upper() for c in df.columns]

        hook = SnowflakeHook(snowflake_conn_id="snowflake_transit")
        conn = hook.get_conn()

        try:
            success, num_chunks, num_rows, _ = write_pandas(
                conn,
                df,
                table_name="OTP_RESULTS",
                database="TRANSIT_OTP",
                schema="RAW",
            )
            if not success:
                raise RuntimeError(f"write_pandas reported failure loading {csv_path}")
            print(f"Loaded {num_rows} rows from {csv_path} in {num_chunks} chunk(s)")
        finally:
            conn.close()

    @task
    def run_dbt() -> None:
        """
        Runs the dbt project's models and tests via subprocess, the
        standard way to invoke dbt (there's no Python-importable
        equivalent of `dbt run` - dbt is a CLI tool by design).

        DBT_PROJECT_DIR points at the copy of transit_dbt mounted into
        this container via include/. dbt also needs a profiles.yml
        with valid Snowflake credentials - rather than re-typing a
        password into a second config file, this reuses the same
        Airflow Connection's credentials by setting them as
        environment variables that profiles.yml can reference.
        """
        import subprocess

        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

        dbt_project_dir = "/usr/local/airflow/include/transit_dbt"

        hook = SnowflakeHook(snowflake_conn_id="snowflake_transit")
        conn = hook.get_connection("snowflake_transit")

        env = {
            **os.environ,
            "DBT_SNOWFLAKE_ACCOUNT": conn.extra_dejson.get("account", "sngwtye-vr40878"),
            "DBT_SNOWFLAKE_USER": conn.login,
            "DBT_SNOWFLAKE_PASSWORD": conn.password,
            "DBT_SNOWFLAKE_WAREHOUSE": conn.extra_dejson.get("warehouse", "COMPUTE_WH"),
            "DBT_SNOWFLAKE_DATABASE": "TRANSIT_OTP",
            "DBT_SNOWFLAKE_ROLE": conn.extra_dejson.get("role", "ACCOUNTADMIN"),
        }

        result = subprocess.run(
            ["dbt", "build", "--project-dir", dbt_project_dir, "--profiles-dir", dbt_project_dir],
            env=env,
            capture_output=True,
            text=True,
        )

        print(result.stdout)
        if result.returncode != 0:
            print(result.stderr)
            raise RuntimeError(
                f"dbt build failed with exit code {result.returncode}. "
                "See stdout/stderr above for details."
            )

    @task
    def generate_briefing() -> None:
        """
        Queries the freshly-built mart table from Snowflake and sends
        a small pre-calculated summary to the Claude API to produce a
        short plain-English ops briefing. The model only ever sees
        numbers already calculated here in Python — it never queries
        Snowflake itself, calculates anything, or takes any action.
        """
        import anthropic
        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

        hook = SnowflakeHook(snowflake_conn_id="snowflake_transit")
        conn = hook.get_conn()

        try:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT stop_id, total_predictions, on_time_pct, avg_delay_seconds
                FROM TRANSIT_OTP.DBT_DEV.MART_OTP_BY_STOP
                ORDER BY on_time_pct ASC
            """)
            rows = cursor.fetchall()
        finally:
            conn.close()

        if not rows:
            raise ValueError("Mart table returned zero rows — dbt may not have run successfully")

        total_predictions = sum(r[1] for r in rows)
        overall_otp = round(sum(r[2] * r[1] for r in rows) / total_predictions, 1)
        avg_delay = round(sum(r[3] * r[1] for r in rows) / total_predictions, 1)
        worst_stops = rows[:3]

        worst_stops_text = "\n".join(
            f"  - {r[0]}: {r[2]}% on-time ({r[1]} predictions)"
            for r in worst_stops
        )

        prompt = f"""You are writing a short daily operations briefing for a transit
operations manager who has limited time and no technical background.

Today's L train on-time performance data:
- Overall on-time percentage: {overall_otp}%
- Average delay: {avg_delay} seconds ({'early' if avg_delay < 0 else 'late'} on average)
- Total predictions analyzed: {total_predictions}

Worst-performing stops today:
{worst_stops_text}

Write a 3-4 sentence plain-English briefing. State the overall performance,
flag the worst-performing stops by name, and note whether today's pattern
looks normal or concerning. Do not invent any numbers beyond what's given.
Do not recommend specific operational actions."""

        api_client = anthropic.Anthropic()
        message = api_client.messages.create(
            model="claude-sonnet-4-6",
            max_tokens=300,
            messages=[{"role": "user", "content": prompt}],
        )

        briefing_text = message.content[0].text
        output_path = f"/tmp/daily_briefing_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"
        with open(output_path, "w") as f:
            f.write(briefing_text)

        print(f"\nDAILY OPS BRIEFING:\n{briefing_text}")
        print(f"\nSaved to {output_path}")

    # Full 4-task dependency chain — each runs only after the previous
    # one succeeds, in this exact order:
    # 1. pull live feed + calculate OTP
    # 2. load raw results to Snowflake
    # 3. run dbt (staging + mart + tests)
    # 4. query mart + generate LLM briefing
    csv_path = calculate_otp()
    load_to_snowflake(csv_path)
    run_dbt()
    generate_briefing()


transit_otp_pipeline()
