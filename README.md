# NYC Subway On-Time Performance Pipeline

A real-time data pipeline that pulls live MTA subway arrival predictions, compares them against the official published schedule, and calculates on-time performance (OTP) by trip and stop.

## What this project does

1. Pulls live GTFS-realtime data from the MTA's public L train feed (protobuf format, no API key required)
2. Matches each live prediction against the static published schedule for that trip
3. Defines an on-time threshold and calculates delay in seconds for every stop
4. Loads the results into Snowflake for analysis
5. Visualizes results in an interactive dashboard, and *(in progress)* summarizes with an LLM-generated daily briefing

## Tech stack

Python · GTFS-realtime (protobuf) · Snowflake · dbt · Apache Airflow · Chart.js (dashboard)

## On-time definition

A train is considered **on time** if its predicted arrival is within **±2 minutes (120 seconds)** of the scheduled arrival time. This threshold isn't handed to you by MTA's data — it has to be defined by the analyst. Two minutes was chosen as a reasonable, defensible buffer based on typical real-world delay tolerance used in transit analytics, and it's symmetric: a train arriving 3 minutes *early* counts as not-on-time too, since early arrivals can also disrupt rider expectations and connections.

## Data modeling (dbt)

Raw data lands in `TRANSIT_OTP.RAW.OTP_RESULTS` and is modeled in two layers:

- **Staging** (`stg_otp_results`, materialized as a view) — reads directly from the raw source, casts epoch timestamps into proper timestamp columns, adds a `delay_direction` label (`EARLY` / `EXACT` / `LATE`), and filters out any row missing a trip or stop ID.
- **Mart** (`mart_otp_by_stop`, materialized as a table) — aggregates the staging layer by route and stop, calculating total predictions, on-time count, average/min/max delay, and an `on_time_pct` metric per stop. Built as a table rather than a view since this is the layer a dashboard would query directly, and recomputing the aggregation on every dashboard refresh isn't necessary.

This mart model independently surfaced `L01N` as the worst-performing stop, which matches the same stop flagged earlier through manual inspection of the worst individual delays in the rush-hour snapshot — a useful cross-check that the aggregation logic is behaving correctly, not just running without errors.

### Tests

9 dbt tests run across both models:
- `not_null` checks on key identifier and metric columns (trip ID, stop ID, delay, on-time percentage, total predictions)
- `accepted_values` on `delay_direction`, restricting it to `EARLY` / `EXACT` / `LATE`
- A custom singular test (`assert_on_time_pct_in_range`) asserting every `on_time_pct` value falls between 0 and 100 — codifying the same kind of sanity check that flagged the suspiciously high 99.4% on-time figure earlier in this project as worth a second look, so that check now runs automatically rather than relying on manually noticing an odd number.



### 1. Realtime trip IDs are not static trip IDs — they're substrings of them

MTA's live feed reports trip IDs like `098350_L..S`. The static published schedule (`stop_times.txt`) stores the *same* trip under an ID like `BSP26GEN-L053-Weekday-00_098350_L..S01R` — a much longer string that contains the realtime ID as a substring, not an exact match.

Naively joining on exact trip ID equality returns zero matches. The fix: match by substring containment, confirmed manually before being implemented in code (one specific stop's predicted vs. scheduled time was checked by hand to validate the matching logic before trusting it at scale).

### 2. GTFS-realtime timestamps are UTC epoch — converting them naively to local time produces a multi-hour error

Predicted arrival times in the feed are Unix epoch timestamps (UTC). Converting them with a naive `datetime.fromtimestamp()` call uses whatever timezone the *machine running the script* happens to be set to — which silently produces incorrect comparisons if that machine isn't set to US Eastern.

This was caught by comparing a converted live prediction (which displayed as early afternoon) against the static schedule for the same trip (which showed the train running in the evening) — a multi-hour mismatch that was too large to be a real-world delay. Fixed by explicitly converting to `America/New_York` using Python's `zoneinfo`, regardless of the host machine's local timezone setting. This also surfaced a second, related issue: GTFS static schedules represent trips that run past midnight using hour values like `24:10:00` rather than rolling over to `00:10:00` the next day — handled explicitly by detecting hour values ≥ 24 and advancing the calendar date accordingly.

### 3. Static schedule files mix multiple service calendars, and a naive trip ID match can compare live data against the wrong day's schedule entirely

MTA's `stop_times.txt` contains trip IDs from **Weekday**, **Saturday**, and **Sunday** service calendars all in one file, distinguished only by a label embedded in the trip ID string (e.g. `...-Weekday-00_...`). A substring match on the numeric trip ID alone can match a static trip ID from the wrong calendar — for example, comparing a live Friday train against a Saturday-only scheduled trip that isn't even running that day.

This was caught by manually inspecting matched results and noticing Saturday/Sunday calendar labels in the static trip IDs on a Friday data pull. Fixed by cross-referencing `calendar.txt` to determine which service ID is actually active for today's day of the week, and filtering the static schedule to only that service **before** attempting any trip ID matching. On one affected run, this excluded 374,686 static schedule rows that belonged to inactive calendars, and directly changed the calculated on-time percentage (from an artificially inflated 88.1% down to a corrected, recalculated figure based only on valid same-day comparisons).

### 4. An interrupted pipeline run left partial duplicate data in the warehouse

A Snowflake load script crashed partway through (a referenced file was missing) after successfully inserting the first file's 181 rows. Re-running the script from scratch reloaded both files correctly, but the warehouse table then contained the first file's rows twice — the original partial load plus the full, corrected reload.

This was caught by comparing the expected total row count (sum of both source files) against the actual row count in Snowflake, finding a mismatch of exactly one file's row count, and confirming via a `GROUP BY` query (on trip ID, stop, scheduled time, and predicted time — deliberately excluding the load timestamp, since each run generates a different timestamp even for duplicate data) that every duplicated row had been loaded exactly twice. Fixed by truncating the table and reloading cleanly in a single pass.

This kind of row-count mismatch is exactly what a `dbt source freshness` or row-count test would catch automatically going forward, rather than relying on manually comparing expected vs. actual totals after every load — a natural next addition once the pipeline is fully orchestrated.

### 5. A manually-triggered run and an independently scheduled run executed within seconds of each other, both correctly loading data

After orchestrating the pipeline with Airflow on a 30-minute schedule, a manual test trigger happened to land in the same window as an already-due scheduled run. Both executed independently and both succeeded, each correctly pulling and loading its own snapshot of the live feed — but since the feed barely changes second-to-second, the two snapshots were nearly identical, making the warehouse briefly look like it had received duplicate data again.

This was caught by checking the audit log for the `load_to_snowflake` task, which showed two distinct Run IDs (one `manual__...`, one `scheduled__...`) executing in the same ~15-second window, rather than one task retrying or running twice. Unlike finding #4, this is not a bug: both runs were legitimate, and the raw table is intentionally designed to retain every load as a historical record rather than overwrite it, which is what makes time-of-day comparisons (see Observed Results below) possible in the first place. The tradeoff is explicit: the mart model's `total_predictions` and `on_time_pct` accumulate across every pipeline run rather than reflecting a single point-in-time snapshot. This is treated as a known, intentional characteristic of the raw/mart layer, to be handled by filtering to a specific time window at the dashboard layer rather than by deduplicating the underlying data.

## Orchestration (Airflow)

The pipeline is fully orchestrated with Apache Airflow (via the Astro CLI, container mode) on a 30-minute schedule — chosen to match the live feed's own refresh cadence, so the scheduling interval has a genuine reason to exist rather than being an arbitrary default.

The DAG (`transit_otp_pipeline`) has four tasks running in strict sequential dependency:

- **`calculate_otp`** — pulls the live feed, applies calendar-aware schedule filtering, computes delay and on-time status for every prediction, writes a timestamped CSV
- **`load_to_snowflake`** — loads that CSV into `TRANSIT_OTP.RAW.OTP_RESULTS` using the `snowflake_transit` Airflow Connection (credentials stored in Airflow's metadata database, never in code)
- **`run_dbt`** — invokes `dbt build` via subprocess against the `include/transit_dbt/` project, running both models and all 9 tests; credentials injected from the same Airflow Connection via environment variables so no password is stored in `profiles.yml`
- **`generate_briefing`** — queries the freshly-built mart table, calculates a summary in Python, and sends it to the Claude API (`claude-sonnet-4-6`) to produce a plain-English ops briefing saved to `/tmp/`

The pipeline is end to end automated: once running, no human step is required between a live feed pull and a generated briefing. The `calculate_otp` task raises an explicit error if zero predictions match the static schedule, rather than silently succeeding with no data.

## Observed results (preliminary)

Two snapshots were pulled and compared on the same Friday:

| Window | On-time % | Avg. delay | Trips observed |
|---|---|---|---|
| 5:10–6:11 AM (early morning) | 99.4% | -23.6 sec (early) | 9 |
| 5:27–6:35 PM (evening rush) | 93.6% | +6.7 sec (late) | 38 |

On-time performance is noticeably higher and trains run slightly *ahead* of schedule during early-morning, low-frequency service, while evening rush-hour service runs closer to schedule on average but with more variance and a higher late-arrival rate. The worst individual delays in the rush-hour snapshot (up to 4 minutes) clustered specifically at the line's northern terminal stops, suggesting delay accumulates progressively across a trip's route rather than appearing randomly.

A closer look at the worst-performing stops across the combined dataset reveals this isn't just a terminal effect: every one of the 12 lowest on-time-percentage stops is northbound (the `N` suffix in MTA's stop-ID convention). Southbound stops in this dataset are uniformly at or near 100% on-time, while northbound stops range from 76.9% (`L01N`) up to the mid-90s. This is a genuinely directional pattern, not just a terminal-stop pattern, and is the kind of finding that would prompt a follow-up question in a real analysis: is this specific to this line, this day, or this time window, and is it consistent across multiple days of data before drawing an operational conclusion.

These are single-day, single-line snapshots, not a representative sample — they're included here as validated proof-of-concept results, not as a general claim about L train performance.

## Dashboard

Two dashboard implementations exist:

**1. Static HTML dashboard (`dashboard.html`)** — built with Chart.js from two validated snapshot CSVs (early morning and evening rush). Interactive snapshot filter, KPI cards, worst-performing-stops bar chart, delay scatter plot. Does not connect live to Snowflake — reflects data at build time. Built as a fallback when Power BI Desktop (Windows-only) couldn't be run on the Mac development environment due to disk space constraints on the Windows VM.

**2. Live Streamlit dashboard (`streamlit_dashboard.py`)** — queries `TRANSIT_OTP.DBT_DEV.MART_OTP_BY_STOP` and `TRANSIT_OTP.RAW.OTP_RESULTS` directly from Snowflake on page load, with a 30-minute cache matching the Airflow pipeline's schedule. Includes a manual "Refresh data" button that clears the cache and re-queries immediately. Shows KPI cards, a worst-15-stops bar chart color-coded by severity, a delay distribution scatter plot with ±2-minute threshold lines, and a full stop-level breakdown table with a progress-bar column for on-time percentage.

To run the live dashboard:
```bash
cd ~/transit-otp-project
source .venv/bin/activate
export SNOWFLAKE_ACCOUNT="sngwtye-vr40878"
export SNOWFLAKE_USER="your-username"
export SNOWFLAKE_PASSWORD="your-password"
streamlit run streamlit_dashboard.py
```

One known operational note: the `target/` folder inside `airflow_otp/include/transit_dbt/` must be deleted before the first Airflow run after copying the dbt project into the container — otherwise dbt runs stale compiled artifacts from the local development machine rather than recompiling from source, producing an empty mart table despite reporting success. This was caught by querying `MART_OTP_BY_STOP` directly after a successful dbt task and finding 0 rows, then tracing the cause to the pre-compiled `target/` folder.

## LLM-generated daily briefing

The final piece of the pipeline uses the Claude API (`claude-sonnet-4-6`) to turn the calculated OTP summary into a short, plain-English paragraph for a non-technical stakeholder. This is deliberately the realistic version of "AI in analytics": the model summarizes numbers an analyst has already calculated and validated, it does not query Snowflake itself, calculate anything, or take any action. The prompt explicitly instructs it not to invent numbers beyond what's provided and not to recommend specific operational actions, keeping it a summary for awareness rather than an autonomous decision-maker.

Sample output, generated from the evening-rush snapshot (668 predictions, 93.6% on-time):

> The L train ran on time for 93.6% of its trips today across 668 tracked predictions, with an average delay of just under 7 seconds — well within the 2-minute on-time window. Three stops stood out as underperformers: L01N (73.7% on-time), L28S (78.9% on-time), and L02N (84.2% on-time), each based on 19 predictions. While the systemwide number looks healthy, those three stops are noticeably behind the rest of the line and may warrant a closer look.

Every number in the generated briefing traces directly back to the validated summary statistics calculated in Python before the API call — a useful check, since it means any number that didn't match the source data would be an immediately visible hallucination, not something to take on faith.

## Status

- [x] Live feed ingestion (protobuf parsing)
- [x] Static schedule matching, with calendar-aware filtering
- [x] On-time performance calculation
- [x] Snowflake warehouse load
- [x] dbt models (staging + mart layers, with tests)
- [x] Airflow orchestration (fully automated, 4-task pipeline)
- [x] Static HTML dashboard (Chart.js, snapshot data)
- [x] Live Streamlit dashboard (Snowflake-connected, auto-refreshing)
- [x] LLM-generated daily ops briefing (Claude API, via Airflow)
