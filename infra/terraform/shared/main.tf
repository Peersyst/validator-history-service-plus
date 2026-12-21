terraform {
  required_version = ">= 1.11"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
  backend "s3" {
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = {
      Region  = var.region
      Env     = "privatenet"
      Project = var.project_name
      Cluster = var.eks_cluster_name
    }
  }
}

data "aws_eks_cluster" "this" {
  count = local.deployment_count
  name  = var.eks_cluster_name
}

locals {
  deployment_count = var.enable_github_actions ? 1 : 0

  allowed_deployment_namespaces = [
    "${var.project_name}-staging",
    "${var.project_name}-production",
  ]
}
