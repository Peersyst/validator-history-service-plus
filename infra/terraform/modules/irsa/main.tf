locals {
  role_name   = "IRSA-${var.project_name}-${var.environment}-${var.component}"
  policy_name = "${local.role_name}-policy"
}

locals {
  namespace = "${var.project_name}-${var.environment}"
}

data "aws_eks_cluster" "this" {
  name = var.eks_cluster_name
}

locals {
  oidc_issuer_url  = data.aws_eks_cluster.this.identity[0].oidc[0].issuer
  oidc_issuer_host = replace(local.oidc_issuer_url, "https://", "")
}

data "aws_iam_openid_connect_provider" "eks" {
  url = local.oidc_issuer_url
}

resource "aws_iam_role" "this" {
  name        = local.role_name
  description = "IRSA role for ${var.component} (namespace ${local.namespace}, env ${var.environment})"
  tags        = var.tags

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRoleWithWebIdentity"
      Principal = { Federated = data.aws_iam_openid_connect_provider.eks.arn }
      Condition = {
        StringEquals = {
          "${local.oidc_issuer_host}:sub" = "system:serviceaccount:${local.namespace}:${var.service_account_name}"
          "${local.oidc_issuer_host}:aud" = "sts.amazonaws.com"
        }
      }
    }]
  })
}

resource "aws_iam_policy" "this" {
  name        = local.policy_name
  description = "Policy for IRSA role ${local.role_name}"
  policy      = var.policy_json
  tags        = var.tags
}

resource "aws_iam_role_policy_attachment" "this" {
  role       = aws_iam_role.this.name
  policy_arn = aws_iam_policy.this.arn
}
