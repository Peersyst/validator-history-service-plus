locals {
  has_suffix = var.suffix != null && var.suffix != ""
  identifier = local.has_suffix ? "${var.project_name}-${var.environment}-${var.suffix}" : "${var.project_name}-${var.environment}"

  base_tags = merge(
    {
      Project = var.project_name
      Env     = var.environment
      Name    = local.identifier
    },
    local.has_suffix ? { Suffix = var.suffix } : {},
  )

  # SG ingress rules need a concrete port. Resolve engine default when var.port is null.
  engine_default_port = {
    postgres = 5432
    mysql    = 3306
    mariadb  = 3306
  }
  port = coalesce(var.port, lookup(local.engine_default_port, var.engine, 5432))

  # Mode flags
  manage_subnet_group   = var.db_subnet_group_name == null
  manage_security_group = var.vpc_security_group_ids == null
  needs_cluster_lookup  = local.manage_subnet_group || local.manage_security_group

  # Connectivity derived from the cluster
  cluster_vpc_id = local.needs_cluster_lookup ? data.aws_eks_cluster.this[0].vpc_config[0].vpc_id : null
  cluster_sg_id  = local.manage_security_group ? data.aws_eks_cluster.this[0].vpc_config[0].cluster_security_group_id : null

  allowed_sg_ids = local.manage_security_group ? compact(concat(var.allowed_security_group_ids, [local.cluster_sg_id])) : []

  effective_subnet_group_name      = local.manage_subnet_group ? aws_db_subnet_group.this[0].name : var.db_subnet_group_name
  effective_vpc_security_group_ids = local.manage_security_group ? [aws_security_group.this[0].id] : var.vpc_security_group_ids
}

data "aws_eks_cluster" "this" {
  count = local.needs_cluster_lookup ? 1 : 0
  name  = var.eks_cluster_name
}

data "aws_subnets" "private" {
  count = local.manage_subnet_group ? 1 : 0

  filter {
    name   = "vpc-id"
    values = [local.cluster_vpc_id]
  }

  tags = {
    "kubernetes.io/role/internal-elb" = "1"
  }
}

resource "aws_db_subnet_group" "this" {
  count       = local.manage_subnet_group ? 1 : 0
  name        = "${local.identifier}-subnet-group"
  description = "Subnet group for ${local.identifier} RDS"
  subnet_ids  = data.aws_subnets.private[0].ids
  tags        = local.base_tags
}

resource "aws_security_group" "this" {
  count       = local.manage_security_group ? 1 : 0
  name        = "${local.identifier}-rds"
  description = "Inbound to ${local.identifier} RDS on tcp/${local.port}"
  vpc_id      = local.cluster_vpc_id
  tags        = local.base_tags
}

resource "aws_vpc_security_group_ingress_rule" "from_sg" {
  for_each = toset(local.allowed_sg_ids)

  security_group_id            = aws_security_group.this[0].id
  referenced_security_group_id = each.value
  ip_protocol                  = "tcp"
  from_port                    = local.port
  to_port                      = local.port
  description                  = "From ${each.value}"
}

resource "aws_vpc_security_group_ingress_rule" "from_cidr" {
  for_each = local.manage_security_group ? toset(var.allowed_cidr_blocks) : toset([])

  security_group_id = aws_security_group.this[0].id
  cidr_ipv4         = each.value
  ip_protocol       = "tcp"
  from_port         = local.port
  to_port           = local.port
  description       = "From ${each.value}"
}

resource "aws_db_instance" "this" {
  identifier = local.identifier

  engine               = var.engine
  engine_version       = var.engine_version
  instance_class       = var.instance_class
  parameter_group_name = var.parameter_group_name
  port                 = local.port

  allocated_storage     = var.allocated_storage
  max_allocated_storage = var.max_allocated_storage
  storage_type          = var.storage_type
  storage_encrypted     = var.storage_encrypted
  kms_key_id            = var.kms_key_id

  db_name                       = var.db_name
  username                      = var.username
  manage_master_user_password   = var.manage_master_user_password ? true : null
  master_user_secret_kms_key_id = var.manage_master_user_password ? var.master_user_secret_kms_key_id : null
  password                      = var.manage_master_user_password || var.password_wo_version != null ? null : var.password
  password_wo                   = var.manage_master_user_password ? null : var.password_wo
  password_wo_version           = var.manage_master_user_password ? null : var.password_wo_version

  db_subnet_group_name   = local.effective_subnet_group_name
  vpc_security_group_ids = local.effective_vpc_security_group_ids
  publicly_accessible    = var.publicly_accessible
  multi_az               = var.multi_az

  backup_retention_period    = var.backup_retention_period
  backup_window              = var.backup_window
  maintenance_window         = var.maintenance_window
  auto_minor_version_upgrade = var.auto_minor_version_upgrade
  apply_immediately          = var.apply_immediately

  deletion_protection       = var.deletion_protection
  skip_final_snapshot       = var.skip_final_snapshot
  final_snapshot_identifier = var.skip_final_snapshot ? null : "${local.identifier}-final-${formatdate("YYYYMMDDhhmmss", timestamp())}"
  snapshot_identifier       = var.snapshot_identifier

  performance_insights_enabled          = var.performance_insights_enabled
  performance_insights_retention_period = var.performance_insights_enabled ? var.performance_insights_retention_period : null
  monitoring_interval                   = var.monitoring_interval
  monitoring_role_arn                   = var.monitoring_interval > 0 ? var.monitoring_role_arn : null
  enabled_cloudwatch_logs_exports       = var.enabled_cloudwatch_logs_exports

  tags = merge(local.base_tags, var.tags)

  lifecycle {
    # final_snapshot_identifier embeds timestamp() — recompute on every plan would
    # try to recreate the instance. The value is only used at destroy time.
    ignore_changes = [final_snapshot_identifier]
  }
}
