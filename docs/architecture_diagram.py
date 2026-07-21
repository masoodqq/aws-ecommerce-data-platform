"""Render the platform architecture as an AWS-icon diagram.

Produces docs/architecture.png using the `diagrams` library (official AWS icons).

Setup:
    pip install diagrams          # Python wrapper
    # Graphviz must also be installed:
    #   macOS:   brew install graphviz
    #   Ubuntu:  sudo apt-get install graphviz

Run:
    python docs/architecture_diagram.py
"""

from diagrams import Cluster, Diagram, Edge
from diagrams.aws.analytics import (
    Athena,
    EMR,
    Glue,
    GlueCrawlers,
    KinesisDataFirehose,
    KinesisDataStreams,
    ManagedStreamingForKafka,
)
from diagrams.aws.compute import Lambda
from diagrams.aws.integration import SNS, SQS, StepFunctions
from diagrams.aws.storage import S3
from diagrams.onprem.client import Users

graph_attr = {
    "fontsize": "20",
    "bgcolor": "white",
    "pad": "0.6",
    "splines": "spline",
    "nodesep": "0.7",
    "ranksep": "1.1",
}

with Diagram(
    "E-Commerce Real-Time & Batch Data Platform",
    filename="docs/architecture",
    show=False,
    direction="LR",
    graph_attr=graph_attr,
):
    sources = Users("Clickstream &\norder generators")

    with Cluster("Streaming Ingestion"):
        kinesis = KinesisDataStreams("Kinesis\nclickstream")
        firehose = KinesisDataFirehose("Firehose")
        lambda_fn = Lambda("Anomaly\ndetector")
        msk = ManagedStreamingForKafka("MSK Serverless\norders.v1")

    with Cluster("Real-Time Signals"):
        sns = SNS("Alerts")
        sqs = SQS("DLQ")

    with Cluster("S3 Lakehouse (medallion)"):
        raw = S3("raw / bronze")
        curated = S3("curated / silver")
        gold = S3("analytics / gold")

    with Cluster("Stream Processing"):
        spark_stream = EMR("Spark Structured\nStreaming")

    with Cluster("Nightly Batch  (Step Functions)"):
        sfn = StepFunctions("Orchestrator")
        crawler = GlueCrawlers("Crawler")
        glue = Glue("Glue ETL\nraw -> curated")
        emr_batch = EMR("Transient EMR\naggregations")

    athena = Athena("Athena\nanalytics")

    # --- Streaming path ---
    sources >> Edge(label="PutRecords") >> kinesis
    kinesis >> firehose >> Edge(label="gzip JSON") >> raw
    kinesis >> lambda_fn
    lambda_fn >> sns
    lambda_fn >> Edge(style="dashed") >> sqs
    sources >> Edge(label="IAM auth") >> msk
    msk >> spark_stream >> Edge(label="Parquet") >> curated

    # --- Batch path ---
    sfn >> crawler >> glue
    raw >> glue >> curated
    sfn >> emr_batch
    curated >> emr_batch >> Edge(label="Parquet") >> gold
    emr_batch >> Edge(style="dashed", label="on failure") >> sns

    # --- Serving ---
    gold >> athena
