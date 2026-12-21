# This is a terraform module, don't define variables here. They are passed from root module (check README.md)

# ---------------------------------------------------------------------------
# Identity
# ---------------------------------------------------------------------------

variable "project_name" {
  description = "Project name (kebab-case)."
  type        = string
}

variable "environment" {
  description = "Environment (e.g. staging, production)."
  type        = string
}

variable "suffix" {
  description = "Optional kebab-case suffix. With suffix → <project>-<env>-<suffix>, without → <project>-<env>. Use it when the project has more than one RDS in the same env."
  type        = string
  default     = null

  validation {
    condition     = var.suffix == null || var.suffix == "" || can(regex("^[a-z0-9][a-z0-9-]*[a-z0-9]$", coalesce(var.suffix, "x")))
    error_message = "suffix must be kebab-case (lowercase letters, digits and dashes)."
  }
}

# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------

variable "engine" {
  description = "RDS engine (postgres, mysql, mariadb...)."
  type        = string
  default     = "postgres"
}

variable "engine_version" {
  description = "Engine version. Null lets AWS pick the default for the engine."
  type        = string
  default     = null
}

variable "port" {
  description = "DB port. Null uses the engine default (5432 / 3306)."
  type        = number
  default     = null
}

variable "parameter_group_name" {
  description = "Existing DB parameter group. Null uses the default for the engine/version."
  type        = string
  default     = null
}

# ---------------------------------------------------------------------------
# Compute & storage
# ---------------------------------------------------------------------------

variable "instance_class" {
  description = "RDS instance class."
  type        = string
  default     = "db.t4g.micro"
}

variable "allocated_storage" {
  description = "Initial allocated storage in GB."
  type        = number
  default     = 20
}

variable "max_allocated_storage" {
  description = "Upper bound for storage autoscaling. Null disables autoscaling."
  type        = number
  default     = null
}

variable "storage_type" {
  description = "Storage type (gp2, gp3, io1, io2)."
  type        = string
  default     = "gp3"
}

variable "storage_encrypted" {
  description = "Encrypt storage at rest."
  type        = bool
  default     = true
}

variable "kms_key_id" {
  description = "KMS key ARN for storage encryption. Null uses the AWS-managed aws/rds key."
  type        = string
  default     = null
}

# ---------------------------------------------------------------------------
# Credentials
# ---------------------------------------------------------------------------
# Default flow: manage_master_user_password = true → AWS creates and rotates a
# secret in Secrets Manager, nothing lands in TF state.
# Without rotation: set manage_master_user_password = false and pass
# password_wo + password_wo_version, e.g. from an ephemeral
# aws_secretsmanager_secret_version. Write-only, so it never lands in plan or
# state either. `password` still works but is stored in state.
# ---------------------------------------------------------------------------

variable "username" {
  description = "Master username."
  type        = string
  default     = "admin"
}

variable "manage_master_user_password" {
  description = "If true, AWS creates and stores the master password in Secrets Manager. Recommended."
  type        = bool
  default     = true
}

variable "master_user_secret_kms_key_id" {
  description = "KMS key for the managed master-user secret. Null uses aws/secretsmanager."
  type        = string
  default     = null
}

variable "password" {
  description = "Master password. Only used when manage_master_user_password = false. Stored in state: prefer password_wo."
  type        = string
  default     = null
  sensitive   = true
}

variable "password_wo" {
  description = "Master password, write-only: sent on apply, never stored in plan or state. Only used when manage_master_user_password = false, with password_wo_version."
  type        = string
  default     = null
  sensitive   = true
  ephemeral   = true
}

variable "password_wo_version" {
  description = "Terraform sends password_wo only when this number changes: bump it after changing the password."
  type        = number
  default     = null
}

variable "db_name" {
  description = "Name of the initial database created at boot. Null skips creation."
  type        = string
  default     = null
}

# ---------------------------------------------------------------------------
# Networking
# ---------------------------------------------------------------------------
# Default flow: pass nothing. The module reads `eks_cluster_name` (default
# "peersyst-dev"), derives the VPC and private subnets, creates an
# `aws_db_subnet_group` from them, and creates a dedicated `aws_security_group`
# that allows database connections from the EKS cluster security group.
#
# Knobs to extend the default:
#   - allowed_security_group_ids / allowed_cidr_blocks: extra sources.
#
# Escape hatches (skip module-managed resources entirely):
#   - db_subnet_group_name: use an existing subnet group.
#   - vpc_security_group_ids: attach existing SGs directly to the RDS. When set,
#     the module does NOT create its own SG and `allowed_*` inputs are ignored.
# ---------------------------------------------------------------------------

variable "eks_cluster_name" {
  description = "EKS cluster used to derive the VPC, private subnets, and cluster SG. Default 'peersyst-dev' (where the general Peersyst infra runs)."
  type        = string
  default     = "peersyst-dev"
}

variable "allowed_security_group_ids" {
  description = "Additional security groups allowed to connect to the database. Ignored when vpc_security_group_ids is set."
  type        = list(string)
  default     = []
}

variable "allowed_cidr_blocks" {
  description = "Extra CIDRs allowed to reach the DB port. Ignored when vpc_security_group_ids is set."
  type        = list(string)
  default     = []
}

variable "db_subnet_group_name" {
  description = "Escape hatch: existing DB subnet group. Null = module creates one from the cluster's private subnets."
  type        = string
  default     = null
}

variable "vpc_security_group_ids" {
  description = "Escape hatch: SGs to attach directly to the RDS. Null = module creates its own SG. When set, allowed_* are ignored."
  type        = list(string)
  default     = null
}

variable "publicly_accessible" {
  description = "Whether the instance gets a public IP. Keep false unless you know what you're doing."
  type        = bool
  default     = false
}

variable "multi_az" {
  description = "Deploy a standby in a second AZ."
  type        = bool
  default     = false
}

# ---------------------------------------------------------------------------
# Backup, maintenance & lifecycle
# ---------------------------------------------------------------------------

variable "backup_retention_period" {
  description = "Days to retain automated backups (0 disables them)."
  type        = number
  default     = 7
}

variable "backup_window" {
  description = "Preferred backup window (UTC, e.g. 03:00-04:00). Null lets AWS pick."
  type        = string
  default     = null
}

variable "maintenance_window" {
  description = "Preferred maintenance window (e.g. Mon:04:00-Mon:05:00). Null lets AWS pick."
  type        = string
  default     = null
}

variable "auto_minor_version_upgrade" {
  description = "Apply minor version upgrades automatically during the maintenance window."
  type        = bool
  default     = true
}

variable "apply_immediately" {
  description = "Apply changes immediately instead of during the next maintenance window. Risky on production."
  type        = bool
  default     = false
}

variable "deletion_protection" {
  description = "Block accidental deletion of the instance."
  type        = bool
  default     = true
}

variable "skip_final_snapshot" {
  description = "Skip the final snapshot on destroy. Leave false on production."
  type        = bool
  default     = false
}

variable "snapshot_identifier" {
  description = "Restore the instance from this snapshot ID on first create. Null = fresh DB."
  type        = string
  default     = null
}

# ---------------------------------------------------------------------------
# Observability
# ---------------------------------------------------------------------------

variable "performance_insights_enabled" {
  description = "Enable Performance Insights."
  type        = bool
  default     = false
}

variable "performance_insights_retention_period" {
  description = "Days to retain Performance Insights data (7 free tier, 731 long-term)."
  type        = number
  default     = 7
}

variable "monitoring_interval" {
  description = "Enhanced Monitoring interval in seconds (0, 1, 5, 10, 15, 30, 60). 0 disables it."
  type        = number
  default     = 0
}

variable "monitoring_role_arn" {
  description = "IAM role ARN for Enhanced Monitoring. Required when monitoring_interval > 0."
  type        = string
  default     = null
}

variable "enabled_cloudwatch_logs_exports" {
  description = "List of log types to export to CloudWatch (e.g. [\"postgresql\", \"upgrade\"])."
  type        = list(string)
  default     = []
}

# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------

variable "tags" {
  description = "Additional tags (merged with the auto Project/Env/Component tags)."
  type        = map(string)
  default     = {}
}
