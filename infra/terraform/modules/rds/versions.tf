terraform {
  # Ephemeral input variables need 1.10, write-only arguments 1.11.
  required_version = ">= 1.11"

  required_providers {
    aws = {
      source = "hashicorp/aws"
      # aws_db_instance.password_wo and its RequiredWith password_wo_version.
      version = ">= 5.89"
    }
  }
}
