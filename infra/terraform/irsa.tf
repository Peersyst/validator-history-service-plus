# The observer and migration Job use separate identities so the observer can
# never read the migration credential.
module "observer_irsa" {
  source = "git::ssh://git@github.com/Peersyst/peersyst-infra.git//tf-modules/irsa?ref=main"

  project_name = var.project_name
  environment  = var.environment
  component    = "observer"

  eks_cluster_name     = var.eks_cluster_name
  namespace            = "vhs-plus-${var.environment}"
  service_account_name = "observer-iamserviceaccount"

  policy_json = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "ReadObserverSecret"
      Effect   = "Allow"
      Action   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
      Resource = module.observer_secret.secret_arn
    }]
  })
}

module "migrations_irsa" {
  source = "git::ssh://git@github.com/Peersyst/peersyst-infra.git//tf-modules/irsa?ref=main"

  project_name = var.project_name
  environment  = var.environment
  component    = "migrations"

  eks_cluster_name     = var.eks_cluster_name
  namespace            = "vhs-plus-${var.environment}"
  service_account_name = "migrations-iamserviceaccount"

  policy_json = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "ReadMigrationsSecret"
      Effect   = "Allow"
      Action   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
      Resource = module.migrations_secret.secret_arn
    }]
  })
}

# ---------------------------------------------------------------------------
# Outputs — must match infra/chart/values/<environment>.yaml:
#   serviceAccount:
#     name: <sa>
#     roleArn: <role_arn>
# ---------------------------------------------------------------------------
output "observer_role_arn" {
  value       = module.observer_irsa.role_arn
  description = "IRSA role ARN for the observer (SA: observer-iamserviceaccount)"
}

output "migrations_role_arn" {
  value       = module.migrations_irsa.role_arn
  description = "IRSA role ARN for the migration Job (SA: migrations-iamserviceaccount)"
}
