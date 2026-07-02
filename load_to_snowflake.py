"""
Day 3 - load your local otp_results CSV files into Snowflake.

Install the required package first (on YOUR machine, not in any sandbox):
    pip install snowflake-connector-python pandas

Run this with:
    python load_to_snowflake.py
"""

import getpass

import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

# ---- Fill these in ----
ACCOUNT = "sngwtye-vr40878"   # your account identifier, confirmed earlier
USER = "SHIVANANDHAN1"        # your Snowflake username
DATABASE = "TRANSIT_OTP"
SCHEMA = "RAW"
WAREHOUSE = "COMPUTE_WH"
TABLE_NAME = "OTP_RESULTS"    # must be UPPERCASE for write_pandas to match cleanly

# CSV files to load - add more paths here as you collect more snapshots
CSV_FILES = [
    "otp_results_run1_5am.csv",
    "otp_results_run2.csv",
]


def connect():
    """
    Prompts for your password at runtime instead of hardcoding it in the
    script. Never commit a password into a file that goes on GitHub later.
    """
    password = getpass.getpass(f"Snowflake password for {USER}: ")

    return snowflake.connector.connect(
        account=ACCOUNT,
        user=USER,
        password=password,
        warehouse=WAREHOUSE,
        database=DATABASE,
        schema=SCHEMA,
    )


def load_csv_to_snowflake(conn, csv_path: str) -> None:
    """Load one CSV file into the OTP_RESULTS table."""
    df = pd.read_csv(csv_path)

    # write_pandas matches DataFrame columns to table columns by name,
    # so column names must be uppercase to match Snowflake's default
    # (Snowflake stores unquoted identifiers in uppercase).
    df.columns = [c.upper() for c in df.columns]

    # loaded_at isn't in your CSV - that's fine, the table's DEFAULT
    # CURRENT_TIMESTAMP() will fill it in automatically on insert, as
    # long as we don't try to pass a LOADED_AT column ourselves.

    success, num_chunks, num_rows, _ = write_pandas(
        conn,
        df,
        table_name=TABLE_NAME,
        database=DATABASE,
        schema=SCHEMA,
    )

    status = "OK" if success else "FAILED"
    print(f"  [{status}] {csv_path}: loaded {num_rows} rows in {num_chunks} chunk(s)")


if __name__ == "__main__":
    print(f"Connecting to Snowflake account: {ACCOUNT}")
    connection = connect()

    try:
        print(f"\nLoading {len(CSV_FILES)} file(s) into {DATABASE}.{SCHEMA}.{TABLE_NAME}...")
        for path in CSV_FILES:
            load_csv_to_snowflake(connection, path)

        print("\nVerifying total row count in Snowflake...")
        cursor = connection.cursor()
        cursor.execute(f"SELECT COUNT(*) FROM {DATABASE}.{SCHEMA}.{TABLE_NAME}")
        total_rows = cursor.fetchone()[0]
        print(f"  Total rows now in {TABLE_NAME}: {total_rows}")

    finally:
        connection.close()
        print("\nConnection closed.")
