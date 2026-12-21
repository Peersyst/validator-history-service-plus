moved {
  from = module.deployments
  to   = module.deployments[0]
}

module "deployments" {
  count  = local.deployment_count
  source = "../modules/github-deployments"

  project_name   = var.project_name
  subject_filter = "repo:Peersyst/${var.github_repository}:ref:refs/heads/main"

  policies = {
    eks-access = jsonencode({
      Version = "2012-10-17"
      Statement = [{
        Effect   = "Allow"
        Action   = ["eks:DescribeCluster"]
        Resource = "*"
      }]
    })
  }
}

moved {
  from = aws_eks_access_entry.deployments
  to   = aws_eks_access_entry.deployments[0]
}

resource "aws_eks_access_entry" "deployments" {
  count = local.deployment_count

  cluster_name      = var.eks_cluster_name
  principal_arn     = module.deployments[count.index].role_arn
  kubernetes_groups = ["${var.project_name}-deployments"]
  type              = "STANDARD"

  lifecycle {
    precondition {
      condition     = data.aws_eks_cluster.this[count.index].access_config[0].authentication_mode == "API_AND_CONFIG_MAP"
      error_message = "The EKS cluster must use API_AND_CONFIG_MAP authentication before managing access entries."
    }
  }
}

moved {
  from = aws_eks_access_policy_association.deployments
  to   = aws_eks_access_policy_association.deployments[0]
}

resource "aws_eks_access_policy_association" "deployments" {
  count = local.deployment_count

  cluster_name  = var.eks_cluster_name
  principal_arn = aws_eks_access_entry.deployments[count.index].principal_arn
  policy_arn    = "arn:aws:eks::aws:cluster-access-policy/AmazonEKSAdminPolicy"

  access_scope {
    type       = "namespace"
    namespaces = local.allowed_deployment_namespaces
  }
}

output "role_arn" {
  value       = one(module.deployments[*].role_arn)
  description = "ARN to use in the GitHub Actions workflow (role-to-assume)."
}
