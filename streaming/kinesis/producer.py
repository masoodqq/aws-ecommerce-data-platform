"""Kinesis clickstream producer.

Batches events with PutRecords (up to 500 per call), partitions by user_id so
each user's events stay ordered within a shard, and retries throttled records
with exponential backoff.

Usage:
    python producer.py --stream ecomm-data-platform-dev-clickstream --rate 50
"""

from __future__ import annotations

import argparse
import json
import sys
import time

import boto3

sys.path.append("../../data_generator")
from generate_events import make_clickstream_event  # noqa: E402

MAX_BATCH = 500
MAX_RETRIES = 5


def send_batch(client, stream: str, events: list[dict]) -> int:
    """Send a batch via PutRecords, retrying only failed records."""
    records = [
        {"Data": json.dumps(e).encode(), "PartitionKey": e["user_id"]}
        for e in events
    ]
    sent = 0
    for attempt in range(MAX_RETRIES):
        resp = client.put_records(StreamName=stream, Records=records)
        failed = resp.get("FailedRecordCount", 0)
        sent += len(records) - failed
        if failed == 0:
            return sent
        # Keep only the records that failed (throttled), then back off
        records = [
            rec
            for rec, result in zip(records, resp["Records"])
            if "ErrorCode" in result
        ]
        backoff = 2**attempt * 0.2
        print(f"  {failed} records throttled, retrying in {backoff:.1f}s")
        time.sleep(backoff)
    print(f"  WARNING: dropped {len(records)} records after {MAX_RETRIES} retries")
    return sent


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stream", required=True)
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--rate", type=int, default=50, help="events per second")
    parser.add_argument("--duration", type=int, default=60, help="seconds to run")
    args = parser.parse_args()

    client = boto3.client("kinesis", region_name=args.region)
    total = 0
    start = time.time()

    print(f"Producing ~{args.rate} events/s to {args.stream} for {args.duration}s")
    while time.time() - start < args.duration:
        tick = time.time()
        events = [make_clickstream_event() for _ in range(args.rate)]
        for i in range(0, len(events), MAX_BATCH):
            total += send_batch(client, args.stream, events[i : i + MAX_BATCH])
        # Maintain the target rate
        elapsed = time.time() - tick
        if elapsed < 1:
            time.sleep(1 - elapsed)

    print(f"Done. Sent {total} events in {time.time() - start:.0f}s")


if __name__ == "__main__":
    main()
