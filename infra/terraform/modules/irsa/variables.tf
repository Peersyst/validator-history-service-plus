# This is a terraform module, don't define variables here. They are passed from root module (check README.md)

variable "project_name" {
  description = "Project name (kebab-case)."
  type        = string
}

variable "environment" {
  description = "Environment (e.g. staging, production)."
  type        = string
}

variable "component" {
  description = "Component name (kebab-case). Used in role/policy/SA naming. Example: mimir, loki, tempo."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]*[a-z0-9]$", var.component))
    error_message = "component must be kebab-case."
  }
}

variable "eks_cluster_name" {
  description = "Name of the EKS cluster (used to look up its OIDC provider)."
  type        = string
}

variable "service_account_name" {
  description = "Name of the Kubernetes ServiceAccount that will assume this role."
  type        = string
}

variable "policy_json" {
  description = "IAM policy JSON to attach to the role. Build it with jsonencode({...}) in the caller."
  type        = string
}

variable "tags" {
  description = "Additional tags applied to the role and policy."
  type        = map(string)
  default     = {}
}
