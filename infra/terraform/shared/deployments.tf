module "deployments" {
  source = "git::ssh://git@github.com/Peersyst/peersyst-infra.git//tf-modules/github-deployments?ref=main"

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

resource "aws_eks_access_entry" "deployments" {
  cluster_name      = var.eks_cluster_name
  principal_arn     = module.deployments.role_arn
  kubernetes_groups = ["${var.project_name}-deployments"]
  type              = "STANDARD"

  lifecycle {
    precondition {
      condition     = data.aws_eks_cluster.this.access_config[0].authentication_mode == "API_AND_CONFIG_MAP"
      error_message = "The EKS cluster must use API_AND_CONFIG_MAP authentication before managing access entries."
    }
  }
}

resource "aws_eks_access_policy_association" "deployments" {
  cluster_name  = var.eks_cluster_name
  principal_arn = module.deployments.role_arn
  policy_arn    = "arn:aws:eks::aws:cluster-access-policy/AmazonEKSAdminPolicy"

  access_scope {
    type       = "namespace"
    namespaces = local.allowed_deployment_namespaces
  }

  depends_on = [aws_eks_access_entry.deployments]
}

output "role_arn" {
  value       = module.deployments.role_arn
  description = "ARN to use in the GitHub Actions workflow (role-to-assume)."
}
