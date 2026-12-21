# Default AWS Tags Variables (Do NOT fill here. They are passed from Makefile. Check README.md)
variable "region" {
  default = "us-east-1"
}

variable "environment" {
  description = "Default environment [staging|production]"
}

variable "project_name" {
  description = "Project name used for AWS resource naming and tags"
  default     = "vhs-plus"
}

variable "eks_cluster_name" {
  description = "Name of the EKS cluster where IRSA service accounts will run"
  type        = string
  default     = "peersyst-dev"
}

variable "enable_github_actions" {
  description = "Grant the GitHub Actions deployment group access to SecretProviderClasses."
  type        = bool
  default     = false
  nullable    = false
}
