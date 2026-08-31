# Production-only RDS. Staging reuses the shared `peersyst-dev` RDS, so we
# gate the module on var.environment instead of duplicating an instance.
module "rds" {
  count  = var.environment == "production" ? 1 : 0
  source = "git::ssh://git@github.com/Peersyst/peersyst-infra.git//tf-modules/rds?ref=main"

  project_name     = var.project_name
  environment      = var.environment
  eks_cluster_name = var.eks_cluster_name

  db_name           = "vhs_plus"
  username          = "vhs"
  instance_class    = "db.t4g.medium"
}
