module "observer_secret" {
  source = "./modules/secret"

  project_name = var.project_name
  environment  = var.environment
  name         = "observer"
  description  = "Observer runtime configuration (database, chain, crawl seeds)"
}
