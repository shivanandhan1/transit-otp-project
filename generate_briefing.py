"""
Day 6 (final piece) - generate a plain-English daily ops briefing from
the OTP pipeline's output, using the Claude API.

This is the realistic version of "AI + analytics": automating the
writing step an analyst does daily (summarizing numbers into a short
briefing for a non-technical stakeholder), not building an autonomous
agent or a RAG system. The model only ever sees numbers you've already
calculated and validated - it never queries Snowflake itself, never
makes a decision, and never takes an action. It writes a paragraph.

Install the required package first:
    pip install anthropic pandas

You'll also need an Anthropic API key. Set it as an environment
variable rather than hardcoding it in this file:
    export ANTHROPIC_API_KEY="your-key-here"

Run this with:
    python generate_briefing.py
"""

import os

import pandas as pd
from anthropic import Anthropic

# claude-sonnet-4-6 is Anthropic's current balanced mid-tier model as of
# June 2026 - a good fit for a short, low-stakes summarization task like
# this. Swap to claude-haiku-4-5-20251001 if you want a faster, cheaper
# model for a high-frequency briefing (e.g. running every 30 minutes
# alongside the pipeline), since this task doesn't need Opus-level
# reasoning.
MODEL = "claude-sonnet-4-6"

OTP_RESULTS_CSV = "otp_results.csv"  # output of calculate_otp.py


def summarize_otp_data(df: pd.DataFrame) -> dict:
    """
    Calculate the same kind of summary stats a human analyst would pull
    before writing a briefing - this is real Python/pandas work, not
    something delegated to the LLM. The model only ever sees the
    output of this function, never the raw 800+ row dataset.
    """
    overall_otp_pct = round(df["on_time"].mean() * 100, 1)
    avg_delay = round(df["delay_seconds"].mean(), 1)
    total_predictions = len(df)

    by_stop = (
        df.groupby("stop_id")
        .agg(total=("delay_seconds", "count"), on_time=("on_time", "sum"))
        .reset_index()
    )
    by_stop["on_time_pct"] = round(by_stop["on_time"] / by_stop["total"] * 100, 1)
    worst_stops = by_stop.sort_values("on_time_pct").head(3)

    return {
        "overall_otp_pct": overall_otp_pct,
        "avg_delay_seconds": avg_delay,
        "total_predictions": total_predictions,
        "worst_stops": worst_stops.to_dict(orient="records"),
    }


def build_prompt(summary: dict) -> str:
    """
    Construct the prompt sent to Claude. Note this is explicitly a
    SUMMARIZATION prompt - it asks the model to describe numbers
    already calculated, not to calculate anything itself, and not to
    take any action. This distinction matters if you're ever asked in
    an interview to explain exactly what the AI layer does and doesn't
    do in this pipeline.
    """
    worst_stops_text = "\n".join(
        f"  - {stop['stop_id']}: {stop['on_time_pct']}% on-time ({stop['total']} predictions)"
        for stop in summary["worst_stops"]
    )

    return f"""You are writing a short daily operations briefing for a transit
operations manager who has limited time and no technical background.

Today's L train on-time performance data:
- Overall on-time percentage: {summary['overall_otp_pct']}%
- Average delay: {summary['avg_delay_seconds']} seconds ({'early' if summary['avg_delay_seconds'] < 0 else 'late'} on average)
- Total predictions analyzed: {summary['total_predictions']}

Worst-performing stops today:
{worst_stops_text}

Write a 3-4 sentence plain-English briefing. State the overall
performance, flag the worst-performing stops by name, and note
whether today's pattern looks normal or concerning, given that an
on-time threshold of plus-or-minus 2 minutes is being used. Do not
invent any numbers beyond what's given above. Do not recommend
specific operational actions - this is a summary for awareness, not
a directive."""


def generate_briefing(summary: dict) -> str:
    """Send the summary to Claude and return the generated briefing text."""
    client = Anthropic()  # reads ANTHROPIC_API_KEY from the environment

    message = client.messages.create(
        model=MODEL,
        max_tokens=300,
        messages=[{"role": "user", "content": build_prompt(summary)}],
    )

    return message.content[0].text


if __name__ == "__main__":
    if "ANTHROPIC_API_KEY" not in os.environ:
        raise SystemExit(
            "ANTHROPIC_API_KEY environment variable not set.\n"
            "Run: export ANTHROPIC_API_KEY='your-key-here'"
        )

    print(f"Loading {OTP_RESULTS_CSV}...")
    otp_df = pd.read_csv(OTP_RESULTS_CSV)

    print("Summarizing data...")
    data_summary = summarize_otp_data(otp_df)
    print(f"  Overall OTP: {data_summary['overall_otp_pct']}%")
    print(f"  Worst stop: {data_summary['worst_stops'][0]['stop_id']}")

    print(f"\nGenerating briefing with {MODEL}...")
    briefing_text = generate_briefing(data_summary)

    print("\n" + "=" * 60)
    print("DAILY OPS BRIEFING")
    print("=" * 60)
    print(briefing_text)
    print("=" * 60)

    output_path = "daily_briefing.txt"
    with open(output_path, "w") as f:
        f.write(briefing_text)
    print(f"\nSaved to {output_path}")
