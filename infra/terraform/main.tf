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
      Env     = var.environment
      Project = var.project_name
      Cluster = var.eks_cluster_name
    }
  }
}
