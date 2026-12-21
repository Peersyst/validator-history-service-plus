output "db_instance_id" {
  value       = aws_db_instance.this.id
  description = "RDS instance identifier."
}

output "db_instance_arn" {
  value       = aws_db_instance.this.arn
  description = "RDS instance ARN."
}

output "db_instance_endpoint" {
  value       = aws_db_instance.this.endpoint
  description = "Connection endpoint (host:port)."
}

output "db_instance_address" {
  value       = aws_db_instance.this.address
  description = "DNS hostname of the instance."
}

output "db_instance_port" {
  value       = aws_db_instance.this.port
  description = "Port the instance is listening on."
}

output "db_instance_resource_id" {
  value       = aws_db_instance.this.resource_id
  description = "RDS resource ID (used in IAM database authentication policies)."
}

output "master_user_secret_arn" {
  value       = try(aws_db_instance.this.master_user_secret[0].secret_arn, null)
  description = "ARN of the AWS-managed master user secret in Secrets Manager. Null when manage_master_user_password = false."
}

output "security_group_id" {
  value       = try(aws_security_group.this[0].id, null)
  description = "ID of the module-managed SG (null when vpc_security_group_ids was provided)."
}

output "db_subnet_group_name" {
  value       = local.effective_subnet_group_name
  description = "Name of the DB subnet group in use (module-managed or escape-hatch)."
}
