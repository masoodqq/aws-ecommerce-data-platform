# ---------------------------------------------------------------------------
# Streaming ingestion: Kinesis Data Streams (clickstream) + MSK Serverless (orders)
# ---------------------------------------------------------------------------

# --- Kinesis: high-volume clickstream events -------------------------------

resource "aws_kinesis_stream" "clickstream" {
  name             = "${local.prefix}-clickstream"
  shard_count      = var.kinesis_shard_count
  retention_period = 48

  shard_level_metrics = [
    "IncomingBytes",
    "OutgoingBytes",
    "IteratorAgeMilliseconds",
  ]

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }
}

# Firehose delivers the raw stream to S3 untouched (bronze layer, replayable)
resource "aws_kinesis_firehose_delivery_stream" "clickstream_to_s3" {
  name        = "${local.prefix}-clickstream-raw"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.clickstream.arn
    role_arn           = aws_iam_role.firehose.arn
  }

  extended_s3_configuration {
    role_arn            = aws_iam_role.firehose.arn
    bucket_arn          = aws_s3_bucket.data_lake.arn
    prefix              = "raw/clickstream/dt=!{timestamp:yyyy-MM-dd}/hr=!{timestamp:HH}/"
    error_output_prefix = "errors/clickstream/!{firehose:error-output-type}/dt=!{timestamp:yyyy-MM-dd}/"
    buffering_size      = 64
    buffering_interval  = 300
    compression_format  = "GZIP"
  }
}

# --- Lambda: real-time consumer for fraud/anomaly signals ------------------

data "archive_file" "anomaly_lambda" {
  type        = "zip"
  source_file = "${path.module}/../streaming/kinesis/lambda_consumer.py"
  output_path = "${path.module}/.build/lambda_consumer.zip"
}

resource "aws_lambda_function" "anomaly_detector" {
  function_name    = "${local.prefix}-anomaly-detector"
  role             = aws_iam_role.lambda_consumer.arn
  runtime          = "python3.12"
  handler          = "lambda_consumer.handler"
  filename         = data.archive_file.anomaly_lambda.output_path
  source_code_hash = data.archive_file.anomaly_lambda.output_base64sha256
  timeout          = 60
  memory_size      = 256

  environment {
    variables = {
      ALERTS_TOPIC_ARN     = aws_sns_topic.alerts.arn
      HIGH_VALUE_THRESHOLD = "500"
    }
  }
}

resource "aws_lambda_event_source_mapping" "kinesis_to_lambda" {
  event_source_arn                   = aws_kinesis_stream.clickstream.arn
  function_name                      = aws_lambda_function.anomaly_detector.arn
  starting_position                  = "LATEST"
  batch_size                         = 200
  maximum_batching_window_in_seconds = 10
  parallelization_factor             = 2
  maximum_retry_attempts             = 3
  bisect_batch_on_function_error     = true

  destination_config {
    on_failure {
      destination_arn = aws_sqs_queue.lambda_dlq.arn
    }
  }
}

resource "aws_sns_topic" "alerts" {
  name = "${local.prefix}-alerts"
}

resource "aws_sqs_queue" "lambda_dlq" {
  name                      = "${local.prefix}-anomaly-dlq"
  message_retention_seconds = 1209600 # 14 days
}

# --- MSK Serverless: transactional order events ----------------------------

resource "aws_vpc" "platform" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = "${local.prefix}-vpc" }
}

resource "aws_subnet" "private" {
  count             = 3
  vpc_id            = aws_vpc.platform.id
  cidr_block        = cidrsubnet(var.vpc_cidr, 4, count.index)
  availability_zone = data.aws_availability_zones.available.names[count.index]
  tags              = { Name = "${local.prefix}-private-${count.index}" }
}

resource "aws_security_group" "msk" {
  name_prefix = "${local.prefix}-msk-"
  vpc_id      = aws_vpc.platform.id

  ingress {
    from_port   = 9098
    to_port     = 9098
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_msk_serverless_cluster" "orders" {
  cluster_name = "${local.prefix}-orders"

  vpc_config {
    subnet_ids         = aws_subnet.private[*].id
    security_group_ids = [aws_security_group.msk.id]
  }

  client_authentication {
    sasl {
      iam {
        enabled = true
      }
    }
  }
}
