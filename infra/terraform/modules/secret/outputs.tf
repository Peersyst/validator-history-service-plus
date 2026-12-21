output "secret_arn" {
  value       = aws_secretsmanager_secret.this.arn
  description = "ARN of the secret. Use it in IAM policies that need to read this specific secret."
}

output "secret_id" {
  value       = aws_secretsmanager_secret.this.id
  description = "ID of the secret (same as ARN for Secrets Manager)."
}

output "secret_name" {
  value       = aws_secretsmanager_secret.this.name
  description = "Final secret name (<project>/<env>/<name>). Use it as objectName in SecretProviderClass."
}