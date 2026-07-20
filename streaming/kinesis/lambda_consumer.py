"""Real-time anomaly detector — Lambda consumer for the Kinesis clickstream.

Flags two signal types and publishes them to SNS:
  1. High-value checkouts (price * quantity above threshold)
  2. Rapid-fire sessions (>20 events from one session in a single batch,
     a crude bot-detection heuristic)

Failures raise, so the event source mapping bisects the batch and eventually
routes poison records to the SQS DLQ configured in Terraform.
"""

from __future__ import annotations

import base64
import json
import logging
import os
from collections import Counter

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

sns = boto3.client("sns")

ALERTS_TOPIC_ARN = os.environ["ALERTS_TOPIC_ARN"]
HIGH_VALUE_THRESHOLD = float(os.environ.get("HIGH_VALUE_THRESHOLD", "500"))
SESSION_BURST_LIMIT = 20


def parse_record(record: dict) -> dict:
    payload = base64.b64decode(record["kinesis"]["data"])
    return json.loads(payload)


def handler(event: dict, _context) -> dict:
    events = [parse_record(r) for r in event["Records"]]
    logger.info("Processing batch of %d events", len(events))

    alerts: list[dict] = []

    # Signal 1: high-value checkouts
    for e in events:
        if e.get("event_type") == "checkout":
            order_value = e.get("price", 0) * max(e.get("quantity", 0), 1)
            if order_value >= HIGH_VALUE_THRESHOLD:
                alerts.append(
                    {
                        "type": "HIGH_VALUE_CHECKOUT",
                        "user_id": e["user_id"],
                        "order_value": round(order_value, 2),
                        "event_id": e["event_id"],
                    }
                )

    # Signal 2: session bursts
    session_counts = Counter(e["session_id"] for e in events)
    for session_id, count in session_counts.items():
        if count > SESSION_BURST_LIMIT:
            alerts.append(
                {
                    "type": "SESSION_BURST",
                    "session_id": session_id,
                    "events_in_batch": count,
                }
            )

    for alert in alerts:
        sns.publish(
            TopicArn=ALERTS_TOPIC_ARN,
            Subject=f"Clickstream alert: {alert['type']}",
            Message=json.dumps(alert),
        )

    logger.info("Published %d alerts", len(alerts))
    return {"processed": len(events), "alerts": len(alerts)}
