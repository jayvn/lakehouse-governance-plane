locals {
  name_prefix = "${var.project_name}-${var.environment}"
  common_tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "terraform"
    DataDomain  = "governed-iceberg-lakehouse"
    Compliance  = "nFADP-GDPR-FINMA-aligned"
  }
}

resource "aws_kms_key" "lakehouse" {
  description             = "Customer-managed KMS key for ${local.name_prefix} Iceberg warehouse encryption"
  deletion_window_in_days = 30
  enable_key_rotation     = var.enable_kms_key_rotation
  tags                    = local.common_tags
}

resource "aws_kms_alias" "lakehouse" {
  name          = "alias/${local.name_prefix}-iceberg"
  target_key_id = aws_kms_key.lakehouse.key_id
}

resource "aws_s3_bucket" "warehouse" {
  bucket_prefix = "${local.name_prefix}-iceberg-"
  force_destroy = false
  tags          = local.common_tags
}

resource "aws_s3_bucket_public_access_block" "warehouse" {
  bucket                  = aws_s3_bucket.warehouse.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "warehouse" {
  bucket = aws_s3_bucket.warehouse.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "warehouse" {
  bucket = aws_s3_bucket.warehouse.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.lakehouse.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "warehouse" {
  bucket = aws_s3_bucket.warehouse.id

  rule {
    id     = "abort-incomplete-and-expire-noncurrent"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }

    noncurrent_version_expiration {
      noncurrent_days = 90
    }
  }
}

resource "aws_glue_catalog_database" "governed" {
  name         = replace("${local.name_prefix}_governed", "-", "_")
  description  = "Apache Iceberg v2 catalog database for governed telemetry tables"
  location_uri = "s3://${aws_s3_bucket.warehouse.bucket}/warehouse/"
}

data "aws_iam_policy_document" "worker_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [var.eks_oidc_provider_arn]
    }

    condition {
      test     = "StringEquals"
      variable = "${var.eks_oidc_provider_url}:sub"
      values   = ["system:serviceaccount:${var.k8s_namespace}:${var.k8s_service_account}"]
    }
  }
}

resource "aws_iam_role" "worker_irsa" {
  name               = "${local.name_prefix}-worker-irsa"
  assume_role_policy = data.aws_iam_policy_document.worker_assume_role.json
  tags               = local.common_tags
}

data "aws_iam_policy_document" "worker_permissions" {
  statement {
    sid = "IcebergWarehouseReadWrite"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:ListBucket",
      "s3:GetBucketLocation",
    ]
    resources = [
      aws_s3_bucket.warehouse.arn,
      "${aws_s3_bucket.warehouse.arn}/*",
    ]
  }

  statement {
    sid = "LakehouseKmsUsage"
    actions = [
      "kms:Decrypt",
      "kms:Encrypt",
      "kms:GenerateDataKey",
      "kms:DescribeKey",
    ]
    resources = [aws_kms_key.lakehouse.arn]
  }

  statement {
    sid = "GlueIcebergCatalog"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:CreateTable",
      "glue:UpdateTable",
    ]
    resources = [
      "arn:aws:glue:${var.aws_region}:*:catalog",
      "arn:aws:glue:${var.aws_region}:*:database/${aws_glue_catalog_database.governed.name}",
      "arn:aws:glue:${var.aws_region}:*:table/${aws_glue_catalog_database.governed.name}/*",
    ]
  }
}

resource "aws_iam_policy" "worker_permissions" {
  name        = "${local.name_prefix}-worker-policy"
  description = "Least-privilege S3/KMS/Glue access for lakehouse-governance-plane workers"
  policy      = data.aws_iam_policy_document.worker_permissions.json
  tags        = local.common_tags
}

resource "aws_iam_role_policy_attachment" "worker_permissions" {
  role       = aws_iam_role.worker_irsa.name
  policy_arn = aws_iam_policy.worker_permissions.arn
}

data "aws_iam_policy_document" "snowflake_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "AWS"
      identifiers = [var.snowflake_iam_user_arn]
    }

    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = [var.snowflake_external_id]
    }
  }
}

resource "aws_iam_role" "snowflake_external_volume" {
  name               = "${local.name_prefix}-snowflake-extvol"
  assume_role_policy = data.aws_iam_policy_document.snowflake_assume_role.json
  tags               = local.common_tags
}

data "aws_iam_policy_document" "snowflake_readonly" {
  statement {
    sid = "SnowflakeIcebergReadOnly"
    actions = [
      "s3:GetObject",
      "s3:GetObjectVersion",
      "s3:ListBucket",
      "s3:GetBucketLocation",
    ]
    resources = [
      aws_s3_bucket.warehouse.arn,
      "${aws_s3_bucket.warehouse.arn}/*",
    ]
  }

  statement {
    sid       = "SnowflakeKmsDecrypt"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [aws_kms_key.lakehouse.arn]
  }
}

resource "aws_iam_policy" "snowflake_readonly" {
  name        = "${local.name_prefix}-snowflake-ro"
  description = "Read-only S3/KMS access for Snowflake External Iceberg Tables"
  policy      = data.aws_iam_policy_document.snowflake_readonly.json
  tags        = local.common_tags
}

resource "aws_iam_role_policy_attachment" "snowflake_readonly" {
  role       = aws_iam_role.snowflake_external_volume.name
  policy_arn = aws_iam_policy.snowflake_readonly.arn
}
