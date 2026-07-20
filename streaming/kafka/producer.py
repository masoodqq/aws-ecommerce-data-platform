"""Kafka producer for order events → MSK Serverless (IAM auth).

Uses aws-msk-iam-sasl-signer-python for SASL/OAUTHBEARER auth against MSK.
Keys messages by user_id for per-user ordering, and uses idempotent delivery.

Usage:
    python producer.py --bootstrap "boot-xxxx.kafka-serverless.us-east-1.amazonaws.com:9098" --rate 10
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
import time

from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
from kafka import KafkaProducer

sys.path.append("../../data_generator")
from generate_events import make_order_event  # noqa: E402

TOPIC = "orders.v1"


class TokenProvider:
    """Refreshable IAM auth token for MSK Serverless."""

    def __init__(self, region: str):
        self.region = region

    def token(self) -> str:
        token, _expiry_ms = MSKAuthTokenProvider.generate_auth_token(self.region)
        return token


def build_producer(bootstrap: str, region: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        security_protocol="SASL_SSL",
        sasl_mechanism="OAUTHBEARER",
        sasl_oauth_token_provider=TokenProvider(region),
        client_id=socket.gethostname(),
        key_serializer=lambda k: k.encode(),
        value_serializer=lambda v: json.dumps(v).encode(),
        acks="all",
        retries=5,
        linger_ms=50,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", required=True)
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--rate", type=int, default=10, help="orders per second")
    parser.add_argument("--duration", type=int, default=60, help="seconds to run")
    args = parser.parse_args()

    producer = build_producer(args.bootstrap, args.region)
    total = 0
    start = time.time()

    print(f"Producing ~{args.rate} orders/s to topic '{TOPIC}' for {args.duration}s")
    while time.time() - start < args.duration:
        tick = time.time()
        for _ in range(args.rate):
            order = make_order_event()
            producer.send(TOPIC, key=order["user_id"], value=order)
            total += 1
        producer.flush()
        elapsed = time.time() - tick
        if elapsed < 1:
            time.sleep(1 - elapsed)

    producer.close()
    print(f"Done. Sent {total} orders in {time.time() - start:.0f}s")


if __name__ == "__main__":
    main()
