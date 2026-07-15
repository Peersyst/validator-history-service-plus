module "observer_secret" {
  source = "git::ssh://git@github.com/Peersyst/peersyst-infra.git//tf-modules/secret?ref=main"

  project_name = var.project_name
  environment  = var.environment
  name         = "observer"
  description  = "Observer runtime configuration (database, chain, crawl seeds)"
}

module "migrations_secret" {
  source = "git::ssh://git@github.com/Peersyst/peersyst-infra.git//tf-modules/secret?ref=main"

  project_name = var.project_name
  environment  = var.environment
  name         = "migrations"
  description  = "Migration job configuration (database with migration role)"
}
