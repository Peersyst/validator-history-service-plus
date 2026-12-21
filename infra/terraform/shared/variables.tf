variable "region" {
  description = "AWS region containing the EKS cluster"
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Project name used for shared AWS and Kubernetes resources"
  type        = string
  default     = "vhs-plus"
}

variable "enable_github_actions" {
  description = "Create the GitHub Actions deployment role and its EKS access."
  type        = bool
  default     = false
  nullable    = false
}

variable "github_repository" {
  description = "GitHub repository name used for Actions OIDC trust"
  type        = string
  default     = "validator-history-service-plus"
}

variable "eks_cluster_name" {
  description = "Name of the EKS cluster hosting the observer"
  type        = string
  default     = "peersyst-dev"
}
