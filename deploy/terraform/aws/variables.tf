variable "project_name" {
  description = "Short DNS-safe prefix for governed lakehouse AWS resources."
  type        = string
  default     = "lakehouse-gov-plane"
}

variable "environment" {
  description = "Deployment environment label (dev, staging, prod)."
  type        = string
  default     = "prod"
}

variable "aws_region" {
  description = "AWS region for data residency (defaults to Zurich eu-central-2)."
  type        = string
  default     = "eu-central-2"
}

variable "eks_oidc_provider_arn" {
  description = "ARN of the EKS IAM OIDC identity provider for IRSA."
  type        = string
  default     = "arn:aws:iam::111122223333:oidc-provider/oidc.eks.eu-central-2.amazonaws.com/id/EXAMPLE0000000000000000000000000"
}

variable "eks_oidc_provider_url" {
  description = "OIDC issuer URL without https:// scheme."
  type        = string
  default     = "oidc.eks.eu-central-2.amazonaws.com/id/EXAMPLE0000000000000000000000000"
}

variable "k8s_namespace" {
  description = "Kubernetes namespace hosting the governance-worker deployment."
  type        = string
  default     = "data-governance"
}

variable "k8s_service_account" {
  description = "Kubernetes ServiceAccount name bound to the worker IRSA role."
  type        = string
  default     = "lakehouse-governance-plane"
}

variable "snowflake_iam_user_arn" {
  description = "Snowflake External Volume IAM user ARN for read-only Iceberg federation."
  type        = string
  default     = "arn:aws:iam::444455556666:user/snowflake-extvol-placeholder"
}

variable "snowflake_external_id" {
  description = "ExternalId issued by Snowflake DESC EXTERNAL VOLUME."
  type        = string
  default     = "SNOWFLAKE_EXTERNAL_ID_PLACEHOLDER"
}

variable "enable_kms_key_rotation" {
  description = "Enable automatic annual KMS key rotation."
  type        = bool
  default     = true
}
