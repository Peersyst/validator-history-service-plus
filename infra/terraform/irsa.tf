# The observer and the migration Job share one identity and one credential. The
# observer manages table partitions at runtime, so its database user needs DDL
# rights anyway and a separate, more privileged migration credential would not
# add a real boundary.
module "observer_irsa" {
  source = "git::ssh://git@github.com/Peersyst/peersyst-infra.git//tf-modules/irsa?ref=main"

  project_name = var.project_name
  environment  = var.environment
  component    = "observer"

  eks_cluster_name     = var.eks_cluster_name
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

# ---------------------------------------------------------------------------
# Outputs — must match infra/chart/values/<environment>.yaml:
#   serviceAccount:
#     name: <sa>
#     roleArn: <role_arn>
# ---------------------------------------------------------------------------
output "observer_role_arn" {
  value       = module.observer_irsa.role_arn
  description = "IRSA role ARN for the observer and migration Job (SA: observer-iamserviceaccount)"
}
