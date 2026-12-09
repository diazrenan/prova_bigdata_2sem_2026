# variables.tf
variable "lab_role_arn" {
  description = "ARN da LabRole do AWS Academy Learner Lab"
  type        = string
}

variable "bucket_name" {
  description = "Nome único global do bucket S3"
  type        = string
}

variable "project_name" {
  description = "Prefixo usado para nomear recursos (job, crawler, database)"
  type        = string
  default     = "mercadofacil"
}

variable "glue_script_s3_path" {
  description = "Caminho s3:// do script PySpark do Glue Job"
  type        = string
}