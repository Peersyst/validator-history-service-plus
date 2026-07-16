terraform {
  required_version = ">= 1.3"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.0"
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

data "aws_eks_cluster" "this" {
  name = var.eks_cluster_name
}

data "aws_eks_cluster_auth" "this" {
  name = var.eks_cluster_name
}

provider "kubernetes" {
  host                   = data.aws_eks_cluster.this.endpoint
  cluster_ca_certificate = base64decode(data.aws_eks_cluster.this.certificate_authority[0].data)
  token                  = data.aws_eks_cluster_auth.this.token
}
