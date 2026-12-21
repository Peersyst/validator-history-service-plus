terraform {
  required_version = ">= 1.3"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    # Only used when cluster access is enabled; with eks_cluster_name unset every
    # Kubernetes resource here has count/for_each 0 and the provider is never called.
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.0"
    }
  }
}
