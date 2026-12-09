# outputs.tf
output "bucket_name" {
  description = "Nome do bucket S3 do Data Lake"
  value       = awscc_s3_bucket.datalake.bucket_name
}

output "glue_job_name" {
  description = "Nome do Glue Job ETL"
  value       = aws_glue_job.etl.name
}

output "glue_crawler_name" {
  description = "Nome do Glue Crawler da camada gold"
  value       = aws_glue_crawler.gold.name
}

output "glue_database_name" {
  description = "Nome do banco no Glue Data Catalog"
  value       = aws_glue_catalog_database.db.name
}