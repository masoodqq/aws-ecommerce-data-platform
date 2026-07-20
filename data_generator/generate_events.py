"""Synthetic e-commerce event generator.

Produces realistic clickstream and order events used by both the Kinesis
and Kafka producers. Can also dump a batch of events to a local JSONL file
for testing the batch pipeline without any AWS infrastructure.

Usage:
    python generate_events.py --count 1000 --out sample_events.jsonl
"""

from __future__ import annotations

import argparse
import json
import random
import uuid
from datetime import datetime, timedelta, timezone

EVENT_TYPES = ["page_view", "add_to_cart", "remove_from_cart", "checkout", "search"]
EVENT_WEIGHTS = [0.60, 0.15, 0.05, 0.10, 0.10]

PRODUCTS = [
    {"product_id": "P-1001", "category": "electronics", "price": 899.00},
    {"product_id": "P-1002", "category": "electronics", "price": 349.50},
    {"product_id": "P-2001", "category": "apparel", "price": 59.99},
    {"product_id": "P-2002", "category": "apparel", "price": 24.99},
    {"product_id": "P-3001", "category": "home", "price": 129.00},
    {"product_id": "P-3002", "category": "home", "price": 45.00},
    {"product_id": "P-4001", "category": "books", "price": 18.99},
    {"product_id": "P-5001", "category": "toys", "price": 34.99},
]

DEVICES = ["mobile", "desktop", "tablet"]
COUNTRIES = ["US", "GB", "DE", "IN", "BR", "JP", "CA"]


def make_clickstream_event(ts: datetime | None = None) -> dict:
    """Build a single clickstream event."""
    product = random.choice(PRODUCTS)
    event_type = random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0]
    ts = ts or datetime.now(timezone.utc)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_timestamp": ts.isoformat(),
        "user_id": f"U-{random.randint(1, 5000):05d}",
        "session_id": str(uuid.uuid4())[:8],
        "product_id": product["product_id"],
        "category": product["category"],
        "price": product["price"],
        "quantity": random.randint(1, 3) if event_type != "page_view" else 0,
        "device": random.choice(DEVICES),
        "country": random.choice(COUNTRIES),
    }


def make_order_event(ts: datetime | None = None) -> dict:
    """Build a single order event (published to Kafka)."""
    items = random.sample(PRODUCTS, k=random.randint(1, 3))
    ts = ts or datetime.now(timezone.utc)
    return {
        "order_id": f"O-{uuid.uuid4().hex[:12]}",
        "order_timestamp": ts.isoformat(),
        "user_id": f"U-{random.randint(1, 5000):05d}",
        "status": random.choices(
            ["placed", "cancelled"], weights=[0.95, 0.05], k=1
        )[0],
        "currency": "USD",
        "items": [
            {
                "product_id": it["product_id"],
                "category": it["category"],
                "unit_price": it["price"],
                "quantity": random.randint(1, 2),
            }
            for it in items
        ],
        "order_total": round(
            sum(it["price"] * 1 for it in items), 2
        ),
        "payment_method": random.choice(["card", "paypal", "apple_pay"]),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--kind", choices=["clickstream", "orders"], default="clickstream")
    parser.add_argument("--out", default="sample_events.jsonl")
    parser.add_argument(
        "--spread-hours",
        type=int,
        default=24,
        help="Spread event timestamps over the past N hours",
    )
    args = parser.parse_args()

    now = datetime.now(timezone.utc)
    maker = make_clickstream_event if args.kind == "clickstream" else make_order_event

    with open(args.out, "w", encoding="utf-8") as f:
        for _ in range(args.count):
            ts = now - timedelta(seconds=random.randint(0, args.spread_hours * 3600))
            f.write(json.dumps(maker(ts)) + "\n")

    print(f"Wrote {args.count} {args.kind} events to {args.out}")


if __name__ == "__main__":
    main()
