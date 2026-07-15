# Default AWS Tags Variables (Do NOT fill here. They are passed from Makefile. Check README.md)
variable "region" {
  default = "us-east-1"
}

variable "environment" {
  description = "Default environment [staging|production]"
}

variable "project_name" {
  description = "Project name that needs to match the repository ej: near-mobile -> https://github.com/Peersyst/near-mobile"
  default     = "validator-history-service-plus"
}

variable "eks_cluster_name" {
  description = "Name of the EKS cluster where IRSA service accounts will run"
  type        = string
  default     = "peersyst-dev"
}
