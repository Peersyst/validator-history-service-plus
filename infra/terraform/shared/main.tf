terraform {
  required_version = ">= 1.3"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
  backend "s3" {
    bucket         = "peersyst-terraform-state"
    region         = "us-east-1"
    encrypt        = "true"
    acl            = "bucket-owner-full-control"
    dynamodb_table = "peersyst-terraform-lock"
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
  name = var.eks_cluster_name
}

locals {
  allowed_deployment_namespaces = [
    "${var.project_name}-staging",
    "${var.project_name}-production",
  ]
}
