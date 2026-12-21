output "role_arn" {
  value       = aws_iam_role.this.arn
  description = "ARN of the IRSA role. Use in Helm values: serviceAccount.annotations.eks.amazonaws.com/role-arn"
}

output "role_name" {
  value       = aws_iam_role.this.name
  description = "Name of the IRSA role."
}

output "service_account_name" {
  value       = var.service_account_name
  description = "Name of the Kubernetes ServiceAccount expected to assume this role."
}
