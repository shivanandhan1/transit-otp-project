"""
Day 2 helper — find the static GTFS trip_id that corresponds to a
realtime trip_id, and compare scheduled vs. predicted arrival times
for one stop, by hand, before any pipeline/SQL is built.

Realtime trip IDs (from pull_feed.py) look like:
    098350_L..S

Static trip IDs (from stop_times.txt) look like:
    BSP26GEN-B088-Weekday-00_098350_L..S65R

The realtime ID is a SUBSTRING of the static ID, not an exact match.
This script finds the static rows that contain a given realtime ID.

Run this with:
    python find_trip_match.py
"""

import pandas as pd

STOP_TIMES_FILE = "stop_times.txt"  # must be in the same folder, or give full path

# Paste in one trip_id you saw printed by pull_feed.py
REALTIME_TRIP_ID = "140950_L..S"


def find_matching_static_trips(stop_times_path: str, realtime_trip_id: str) -> pd.DataFrame:
    """
    Load stop_times.txt and return only the rows whose trip_id
    CONTAINS the realtime_trip_id as a substring.
    """
    # stop_times.txt can be large - only load the columns we need
    df = pd.read_csv(
        stop_times_path,
        usecols=["trip_id", "stop_id", "arrival_time", "departure_time", "stop_sequence"],
    )

    matches = df[df["trip_id"].str.contains(realtime_trip_id, regex=False)]
    return matches


if __name__ == "__main__":
    print(f"Searching for static trips containing: '{REALTIME_TRIP_ID}'\n")

    result = find_matching_static_trips(STOP_TIMES_FILE, REALTIME_TRIP_ID)

    if result.empty:
        print("No match found. This could mean:")
        print("  1. The substring pattern is slightly different than expected")
        print("  2. You need today's specific schedule (weekday vs weekend file)")
        print("  3. Try searching for just part of the ID, e.g. '098350' alone")
    else:
        print(f"Found {len(result)} matching stop_times rows:\n")
        print(result.sort_values("stop_sequence").to_string(index=False))

        print("\n--- Manual comparison ---")
        print("Now take ONE stop_id from this table, find the same stop_id")
        print("in your pull_feed.py output, and compare:")
        print("  scheduled arrival_time (from this file)")
        print("  vs.")
        print("  predicted arrival time (from the live feed)")
