# ---------------------------------------------------------------------------
# Batch processing: Glue (catalog, crawler, raw→curated job) + EMR (aggregations)
# ---------------------------------------------------------------------------

# --- Glue Data Catalog -----------------------------------------------------

resource "aws_glue_catalog_database" "raw" {
  name = "${replace(local.prefix, "-", "_")}_raw"
}

resource "aws_glue_catalog_database" "curated" {
  name = "${replace(local.prefix, "-", "_")}_curated"
}

resource "aws_glue_catalog_database" "analytics" {
  name = "${replace(local.prefix, "-", "_")}_analytics"
}

resource "aws_glue_crawler" "raw_clickstream" {
  name          = "${local.prefix}-raw-clickstream"
  database_name = aws_glue_catalog_database.raw.name
  role          = aws_iam_role.glue.arn

  s3_target {
    path = "s3://${aws_s3_bucket.data_lake.bucket}/raw/clickstream/"
  }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "LOG"
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableGroupingPolicy = "CombineCompatibleSchemas"
    }
  })
}

# --- Glue ETL job: raw → curated -------------------------------------------

resource "aws_s3_object" "glue_script" {
  bucket = aws_s3_bucket.artifacts.bucket
  key    = "scripts/glue_raw_to_curated.py"
  source = "${path.module}/../batch/glue_raw_to_curated.py"
  etag   = filemd5("${path.module}/../batch/glue_raw_to_curated.py")
}

resource "aws_glue_job" "raw_to_curated" {
  name              = "${local.prefix}-raw-to-curated"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  timeout           = 60

  command {
    script_location = "s3://${aws_s3_bucket.artifacts.bucket}/${aws_s3_object.glue_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-enable"
    "--enable-metrics"                   = "true"
    "--enable-spark-ui"                  = "true"
    "--enable-glue-datacatalog"          = "true"
    "--spark-event-logs-path"            = "s3://${aws_s3_bucket.artifacts.bucket}/spark-logs/"
    "--LAKE_BUCKET"                      = aws_s3_bucket.data_lake.bucket
    "--CURATED_DATABASE"                 = aws_glue_catalog_database.curated.name
    "--enable-continuous-cloudwatch-log" = "true"
  }

  execution_property {
    max_concurrent_runs = 1
  }
}

# --- Glue Data Quality (attached to curated clickstream table) -------------

resource "aws_glue_data_quality_ruleset" "clickstream" {
  name    = "${local.prefix}-clickstream-dq"
  ruleset = <<-EOT
    Rules = [
      ColumnCount >= 8,
      IsComplete "event_id",
      IsUnique "event_id",
      IsComplete "event_type",
      ColumnValues "event_type" in ["page_view","add_to_cart","remove_from_cart","checkout","search"],
      ColumnValues "price" >= 0
    ]
  EOT

  target_table {
    database_name = aws_glue_catalog_database.curated.name
    table_name    = "clickstream_events"
  }
}

# --- EMR cluster (transient, launched by Step Functions) -------------------
# The cluster definition lives in orchestration/step_function.json; here we
# only provision the artifacts the cluster needs.

resource "aws_s3_object" "emr_script" {
  bucket = aws_s3_bucket.artifacts.bucket
  key    = "scripts/emr_daily_aggregations.py"
  source = "${path.module}/../batch/emr_daily_aggregations.py"
  etag   = filemd5("${path.module}/../batch/emr_daily_aggregations.py")
}

resource "aws_s3_object" "spark_streaming_script" {
  bucket = aws_s3_bucket.artifacts.bucket
  key    = "scripts/spark_streaming_consumer.py"
  source = "${path.module}/../streaming/kafka/spark_streaming_consumer.py"
  etag   = filemd5("${path.module}/../streaming/kafka/spark_streaming_consumer.py")
}

resource "aws_security_group" "emr" {
  name_prefix = "${local.prefix}-emr-"
  vpc_id      = aws_vpc.platform.id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# --- Step Functions state machine for the nightly batch pipeline -----------

resource "aws_sfn_state_machine" "nightly_batch" {
  name     = "${local.prefix}-nightly-batch"
  role_arn = aws_iam_role.step_functions.arn

  definition = templatefile("${path.module}/../orchestration/step_function.json", {
    glue_job_name    = aws_glue_job.raw_to_curated.name
    crawler_name     = aws_glue_crawler.raw_clickstream.name
    artifacts_bucket = aws_s3_bucket.artifacts.bucket
    lake_bucket      = aws_s3_bucket.data_lake.bucket
    emr_release      = var.emr_release_label
    emr_instance     = var.emr_instance_type
    subnet_id        = aws_subnet.private[0].id
    emr_sg           = aws_security_group.emr.id
    alerts_topic     = aws_sns_topic.alerts.arn
  })
}

# Run every night at 02:00 UTC
resource "aws_scheduler_schedule" "nightly" {
  name                = "${local.prefix}-nightly-batch"
  schedule_expression = "cron(0 2 * * ? *)"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_sfn_state_machine.nightly_batch.arn
    role_arn = aws_iam_role.scheduler.arn
  }
}
