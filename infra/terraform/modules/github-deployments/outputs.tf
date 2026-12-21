output "role_arn" {
  value       = aws_iam_role.this.arn
  description = "ARN of the deployment role. Use as role-to-assume in the GitHub Actions workflow."
}

output "role_name" {
  value       = aws_iam_role.this.name
  description = "Name of the deployment role."
}

output "access_entry_arn" {
  value       = one(aws_eks_access_entry.this[*].access_entry_arn)
  description = "ARN of the cluster access entry. Null when the module is used without cluster access."
}

output "namespaces" {
  value       = [for n in kubernetes_namespace.this : n.metadata[0].name]
  description = "Namespaces created by this module. Empty when create_namespaces is false or cluster access is off."
}
