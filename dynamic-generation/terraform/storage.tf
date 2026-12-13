resource "aws_s3_bucket" "dataset" {
  bucket        = "${var.project_name}-${data.aws_caller_identity.current.account_id}-${var.aws_region}"
  force_destroy = var.force_destroy_dataset_bucket
}

resource "aws_s3_bucket_public_access_block" "dataset" {
  bucket                  = aws_s3_bucket.dataset.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "dataset" {
  bucket = aws_s3_bucket.dataset.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "dataset" {
  bucket = aws_s3_bucket.dataset.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_policy" "dataset" {
  bucket = aws_s3_bucket.dataset.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.dataset.arn, "${aws_s3_bucket.dataset.arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
}

# Content-addressing pins both Lambdas to exactly the same snapshot and rolls cold caches.
resource "aws_s3_object" "roads" {
  bucket       = aws_s3_bucket.dataset.id
  key          = "road-network/${filesha256(local.dataset_path)}.json"
  source       = local.dataset_path
  source_hash  = filesha256(local.dataset_path)
  content_type = "application/json"
  depends_on = [
    aws_s3_bucket_versioning.dataset,
    aws_s3_bucket_server_side_encryption_configuration.dataset,
    aws_s3_bucket_public_access_block.dataset,
  ]
  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_sqs_queue" "failures" {
  for_each                  = toset(["delivery", "generator", "invalid-events"])
  name                      = "${var.project_name}-${each.value}"
  message_retention_seconds = 1209600
  sqs_managed_sse_enabled   = true
}