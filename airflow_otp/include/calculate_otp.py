"""
Day 2.5 (local automation) — calculate on-time performance (OTP)
for EVERY trip and stop in one live feed pull, not just one manually.

This combines what you proved by hand:
  1. Pull and decode the live feed              (pull_feed.py)
  2. Match realtime trip_id -> static trip_id    (find_trip_match.py)
  3. Compare scheduled vs. predicted, compute delay

...into one script that does it for all trips at once and saves
the results to a CSV you can inspect, sanity-check, and later load
into Snowflake.

Run this with:
    python calculate_otp.py
"""

from datetime import datetime, date
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from google.transit import gtfs_realtime_pb2

FEED_URL = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-l"
STOP_TIMES_FILE = "stop_times.txt"
CALENDAR_FILE = "calendar.txt"
NYC_TZ = ZoneInfo("America/New_York")

# Your on-time threshold, decided after the manual L17S comparison.
# Document WHY you picked this number in your README later.
ON_TIME_THRESHOLD_SECONDS = 120  # 2 minutes


def get_active_service_ids(calendar_path: str, today: date) -> list[str]:
    """
    Read calendar.txt and return the service_id(s) that run on today's
    day of the week (e.g. "Weekday", "Saturday", "Sunday").

    This matters because stop_times.txt mixes trip_ids from MULTIPLE
    service calendars (Weekday/Saturday/Sunday all share the same file).
    A naive substring match on trip_id can accidentally match a trip
    from a calendar that isn't even running today - silently comparing
    live Friday trains against a Saturday or Sunday schedule. That bug
    is exactly what an earlier run of this script produced, caught by
    manually inspecting otp_results.csv and noticing Saturday/Sunday
    labels in the matched static_trip_id values on a Friday night.
    """
    calendar_df = pd.read_csv(calendar_path, dtype=str)
    weekday_col = today.strftime("%A").lower()  # e.g. "friday"

    active = calendar_df[calendar_df[weekday_col] == "1"]
    return active["service_id"].tolist()


def fetch_feed(url: str) -> gtfs_realtime_pb2.FeedMessage:
    """Download and parse the protobuf feed into a FeedMessage object."""
    response = requests.get(url, timeout=15)
    response.raise_for_status()

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)
    return feed


def extract_predictions(feed: gtfs_realtime_pb2.FeedMessage) -> pd.DataFrame:
    """
    Pull every (trip_id, stop_id, predicted_arrival) triple out of the
    live feed into a flat DataFrame - one row per stop prediction.
    """
    rows = []
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue

        trip_id = entity.trip_update.trip.trip_id
        route_id = entity.trip_update.trip.route_id

        for stop_time in entity.trip_update.stop_time_update:
            if not stop_time.HasField("arrival"):
                continue
            rows.append(
                {
                    "realtime_trip_id": trip_id,
                    "route_id": route_id,
                    "stop_id": stop_time.stop_id,
                    "predicted_epoch": stop_time.arrival.time,
                }
            )

    return pd.DataFrame(rows)


def load_static_schedule(path: str) -> pd.DataFrame:
    """Load stop_times.txt with only the columns we need."""
    return pd.read_csv(
        path,
        usecols=["trip_id", "stop_id", "arrival_time"],
        dtype={"trip_id": str, "stop_id": str, "arrival_time": str},
    )


def filter_to_active_service(static_schedule: pd.DataFrame, active_service_ids: list[str]) -> pd.DataFrame:
    """
    Keep only static schedule rows whose trip_id embeds one of today's
    active service_id labels (e.g. "Weekday"). MTA's trip_id format is
    something like:
        BSP26GEN-L053-Weekday-00_098350_L..S01R
    so we check whether any active service_id string appears in the
    trip_id, in the position right after the feed/block prefix.

    This is a simplification (string containment rather than a strict
    positional parse of the trip_id format) - worth flagging as a known
    limitation if MTA ever changes their trip_id naming convention.
    """
    pattern = "|".join(active_service_ids)  # e.g. "Weekday" or "Weekday|Saturday"
    mask = static_schedule["trip_id"].str.contains(pattern, regex=True)
    return static_schedule[mask].copy()


def scheduled_time_to_today_epoch(arrival_time: str) -> int:
    """
    GTFS static arrival_time can exceed 24:00:00 (e.g. 24:10:00 means
    12:10 AM the *next* day - this is how GTFS represents trips that
    run past midnight). Convert that into a real epoch timestamp for
    today (or tomorrow, if past midnight), in NYC time.
    """
    hours, minutes, seconds = (int(x) for x in arrival_time.split(":"))
    day_offset = hours // 24
    hours = hours % 24

    today = date.today()
    scheduled_dt = datetime(
        today.year, today.month, today.day, hours, minutes, seconds, tzinfo=NYC_TZ
    )

    if day_offset:
        from datetime import timedelta
        scheduled_dt += timedelta(days=day_offset)

    return int(scheduled_dt.timestamp())


def match_and_calculate_delays(
    predictions: pd.DataFrame, static_schedule: pd.DataFrame
) -> pd.DataFrame:
    """
    For each realtime prediction, find the static trip_id that CONTAINS
    the realtime trip_id as a substring, then join on stop_id to find
    the matching scheduled time, then compute the delay in seconds.
    """
    results = []

    # Build a lookup: for each unique realtime trip_id, find its
    # matching static trip_id(s) once, instead of re-searching for
    # every single stop row (this is the slow naive approach - fine
    # for a few hundred predictions, but flag this as a known
    # optimization opportunity for your README if the dataset grows).
    unique_realtime_ids = predictions["realtime_trip_id"].unique()

    trip_id_map = {}
    for rt_id in unique_realtime_ids:
        matches = static_schedule[static_schedule["trip_id"].str.contains(rt_id, regex=False)]
        if not matches.empty:
            # A realtime trip_id can match more than one static trip_id
            # in edge cases. Take the first match and flag this as a
            # known simplification.
            trip_id_map[rt_id] = matches["trip_id"].iloc[0]

    for _, pred_row in predictions.iterrows():
        rt_id = pred_row["realtime_trip_id"]
        static_trip_id = trip_id_map.get(rt_id)

        if static_trip_id is None:
            continue  # no static match found for this trip - skip and count later

        static_row = static_schedule[
            (static_schedule["trip_id"] == static_trip_id)
            & (static_schedule["stop_id"] == pred_row["stop_id"])
        ]

        if static_row.empty:
            continue  # trip matched, but this specific stop didn't

        scheduled_epoch = scheduled_time_to_today_epoch(static_row["arrival_time"].iloc[0])
        delay_seconds = pred_row["predicted_epoch"] - scheduled_epoch

        results.append(
            {
                "route_id": pred_row["route_id"],
                "realtime_trip_id": rt_id,
                "static_trip_id": static_trip_id,
                "stop_id": pred_row["stop_id"],
                "scheduled_epoch": scheduled_epoch,
                "predicted_epoch": pred_row["predicted_epoch"],
                "delay_seconds": delay_seconds,
                "on_time": abs(delay_seconds) <= ON_TIME_THRESHOLD_SECONDS,
            }
        )

    return pd.DataFrame(results)


if __name__ == "__main__":
    today = date.today()
    print(f"Today is {today.strftime('%A, %Y-%m-%d')}")

    print("\nStep 1/5 - Determining today's active service calendar...")
    active_services = get_active_service_ids(CALENDAR_FILE, today)
    print(f"  Active service_id(s) today: {active_services}")

    print("Step 2/5 - Pulling live feed...")
    feed = fetch_feed(FEED_URL)

    print("Step 3/5 - Extracting predictions...")
    predictions_df = extract_predictions(feed)
    print(f"  Found {len(predictions_df)} stop-level predictions across "
          f"{predictions_df['realtime_trip_id'].nunique()} trips")

    print("Step 4/5 - Loading static schedule and filtering to today's service...")
    static_df_full = load_static_schedule(STOP_TIMES_FILE)
    static_df = filter_to_active_service(static_df_full, active_services)
    excluded = len(static_df_full) - len(static_df)
    print(f"  Loaded {len(static_df_full)} total static rows")
    print(f"  Kept {len(static_df)} rows matching today's service "
          f"(excluded {excluded} rows from other service calendars)")

    print("Step 5/5 - Matching and calculating delays...")
    results_df = match_and_calculate_delays(predictions_df, static_df)

    matched_count = len(results_df)
    total_count = len(predictions_df)
    unmatched_count = total_count - matched_count

    print(f"\nMatched {matched_count} of {total_count} predictions "
          f"({unmatched_count} had no static match - see note below)")

    if matched_count > 0:
        on_time_pct = results_df["on_time"].mean() * 100
        avg_delay = results_df["delay_seconds"].mean()
        print(f"\nOn-time performance: {on_time_pct:.1f}% "
              f"(threshold: +/-{ON_TIME_THRESHOLD_SECONDS} seconds)")
        print(f"Average delay: {avg_delay:.1f} seconds")

        output_path = "otp_results.csv"
        results_df.to_csv(output_path, index=False)
        print(f"\nFull results saved to: {output_path}")
        print("\nSample of results:")
        print(results_df[["route_id", "stop_id", "delay_seconds", "on_time"]].head(10).to_string(index=False))

    if unmatched_count > 0:
        print(f"\nNote: {unmatched_count} predictions had no static schedule match.")
        print("This is expected for some trips (e.g. trips added during service")
        print("changes that aren't in the static schedule). Worth mentioning as")
        print("a known data-quality limitation in your README, with the real")
        print("percentage you observed.")
