locals {
  # Enforced convention: <project>/<env>/<name>
  # Example: xrpl-monitoring/staging/grafana-admin
  // TODO: Fix this prod stuff when migrated all secrets
  secret_name = "${var.project_name}/${var.environment == "production" ? "prod" : var.environment}/${var.name}"

  base_tags = {
    Project = var.project_name
    Env     = var.environment
    Name    = var.name
  }
}

resource "aws_secretsmanager_secret" "this" {
  name        = local.secret_name
  description = var.description != "" ? var.description : "Secret ${local.secret_name}"

  recovery_window_in_days = var.recovery_window_in_days

  tags = merge(local.base_tags, var.tags)
}
