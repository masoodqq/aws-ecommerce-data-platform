variable "aws_region" {
  description = "AWS region to deploy into"
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Project name used as a resource prefix"
  type        = string
  default     = "ecomm-data-platform"
}

variable "environment" {
  description = "Deployment environment (dev/staging/prod)"
  type        = string
  default     = "dev"
}

variable "kinesis_shard_count" {
  description = "Number of shards for the clickstream Kinesis stream"
  type        = number
  default     = 2
}

variable "vpc_cidr" {
  description = "CIDR block for the platform VPC (MSK + EMR)"
  type        = string
  default     = "10.20.0.0/16"
}

variable "emr_release_label" {
  description = "EMR release version"
  type        = string
  default     = "emr-7.1.0"
}

variable "emr_instance_type" {
  description = "Instance type for EMR core/master nodes"
  type        = string
  default     = "m5.xlarge"
}

variable "glue_worker_type" {
  description = "Glue worker type"
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "Number of Glue workers"
  type        = number
  default     = 4
}
