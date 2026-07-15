module "deployments" {
  source = "git::ssh://git@github.com/Peersyst/peersyst-infra.git//tf-modules/github-deployments?ref=main"

  project_name   = var.project_name
  subject_filter = "repo:Peersyst/${var.project_name}:ref:refs/heads/main"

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

output "role_arn" {
  value       = module.deployments.role_arn
  description = "ARN to use in the GitHub Actions workflow (role-to-assume)."
}
