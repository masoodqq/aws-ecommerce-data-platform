output "data_lake_bucket" {
  value = aws_s3_bucket.data_lake.bucket
}

output "artifacts_bucket" {
  value = aws_s3_bucket.artifacts.bucket
}

output "kinesis_stream_name" {
  value = aws_kinesis_stream.clickstream.name
}

output "msk_cluster_arn" {
  value = aws_msk_serverless_cluster.orders.arn
}

output "glue_job_name" {
  value = aws_glue_job.raw_to_curated.name
}

output "state_machine_arn" {
  value = aws_sfn_state_machine.nightly_batch.arn
}

output "alerts_topic_arn" {
  value = aws_sns_topic.alerts.arn
}
