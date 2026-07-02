"""
Day 1 starter script — pull and decode one MTA subway line's
GTFS-realtime feed.

No API key needed (MTA removed that requirement in feed v2.0.0).

Run this with:
    python pull_feed.py
"""

from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from google.transit import gtfs_realtime_pb2

# L train feed. Swap this URL for another line later if you want.
# Full list of MTA feed URLs: https://api.mta.info/#/subwayRealTimeFeeds
FEED_URL = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-l"

# GTFS-realtime timestamps are Unix epoch (UTC). NYC subway schedules run
# on US Eastern time, so we convert explicitly here instead of relying on
# whatever timezone the machine running this script happens to be set to.
# This matters for correctness, not just display - a pipeline shouldn't
# silently change behavior depending on who runs it or from where.
NYC_TZ = ZoneInfo("America/New_York")


def fetch_feed(url: str) -> gtfs_realtime_pb2.FeedMessage:
    """Download and parse the protobuf feed into a FeedMessage object."""
    response = requests.get(url, timeout=15)
    response.raise_for_status()  # raises an error if MTA didn't return 200

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)
    return feed


def print_trip_updates(feed: gtfs_realtime_pb2.FeedMessage, limit: int = 10) -> None:
    """Print the first `limit` trip updates in a readable format."""
    count = 0
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue

        trip = entity.trip_update.trip
        print(f"\nTrip ID: {trip.trip_id}  |  Route: {trip.route_id}")

        for stop_time in entity.trip_update.stop_time_update:
            if stop_time.HasField("arrival"):
                epoch = stop_time.arrival.time
                readable = (
                    datetime.fromtimestamp(epoch, tz=NYC_TZ)
                    .strftime("%Y-%m-%d %H:%M:%S %Z")
                )
            else:
                readable = "No prediction"
            print(f"  Stop: {stop_time.stop_id}  |  Predicted arrival: {readable}")

        count += 1
        if count >= limit:
            break

    if count == 0:
        print("No trip updates found in this feed pull. Try again — feeds refresh every 30-60s.")


if __name__ == "__main__":
    print(f"Pulling feed from: {FEED_URL}\n")
    feed_message = fetch_feed(FEED_URL)

    print(f"Feed timestamp (epoch): {feed_message.header.timestamp}")
    print(f"Total entities in feed: {len(feed_message.entity)}")

    print_trip_updates(feed_message, limit=10)
