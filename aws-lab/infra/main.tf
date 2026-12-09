# ==============================================================================
# 1. ARMAZENAMENTO (DATA LAKE S3 VIA CLOUD CONTROL API - AWSCC)
# ==============================================================================
# O recurso aws_s3_bucket do provider aws 5.x dispara chamadas de leitura de
# atributos (Accelerate, Replication, ObjectLock) bloqueadas por SCP no
# AWS Academy Learner Lab. O awscc_s3_bucket contorna esse bloqueio via
# Cloud Control API e permite declarar o bloqueio de acesso público e o
# status de versionamento diretamente na criação do bucket.

resource "awscc_s3_bucket" "datalake" {
  bucket_name = var.bucket_name

  public_access_block_configuration = {
    block_public_acls       = true
    block_public_policy     = true
    ignore_public_acls      = true
    restrict_public_buckets = true
  }

  versioning_configuration = {
    status = "Suspended"
  }

  tags = [
    {
      key   = "Project"
      value = var.project_name
    },
    {
      key   = "Environment"
      value = "LearnerLab"
    }
  ]
}

# Remove todos os objetos, versões antigas e delete markers antes do destroy
resource "null_resource" "empty_bucket_on_destroy" {
  triggers = {
    bucket_name = awscc_s3_bucket.datalake.bucket_name
  }

  provisioner "local-exec" {
    when    = destroy
    command = <<-EOT
      python3 -c "import boto3; b = boto3.resource('s3').Bucket('${self.triggers.bucket_name}'); b.object_versions.delete()"
    EOT
  }

  depends_on = [awscc_s3_bucket.datalake]
}

# ==============================================================================
# 2. CATÁLOGO DE DADOS (AWS GLUE DATA CATALOG)
# ==============================================================================

resource "aws_glue_catalog_database" "db" {
  name = "${var.project_name}_db"
}

# ==============================================================================
# 3. PROCESSAMENTO ETL SERVERLESS (AWS GLUE JOB 4.0)
# ==============================================================================

resource "aws_glue_job" "etl" {
  name         = "${var.project_name}-etl-job"
  role_arn     = var.lab_role_arn
  glue_version = "4.0"

  command {
    name            = "glueetl"
    script_location = var.glue_script_s3_path
    python_version  = "3"
  }

  default_arguments = {
    "--job-language" = "python"
    "--bucket_name"  = awscc_s3_bucket.datalake.bucket_name
  }

  number_of_workers = 2
  worker_type       = "G.1X"
}

# ==============================================================================
# 4. CATALOGAÇÃO AUTOMÁTICA DA CAMADA GOLD (AWS GLUE CRAWLER)
# ==============================================================================

resource "aws_glue_crawler" "gold" {
  name          = "${var.project_name}-gold-crawler"
  role          = var.lab_role_arn
  database_name = aws_glue_catalog_database.db.name

  s3_target {
    path = "s3://${awscc_s3_bucket.datalake.bucket_name}/gold/"
  }

  depends_on = [awscc_s3_bucket.datalake]
}