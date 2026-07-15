.PHONY: terraform-plan-staging terraform-plan-production \
	terraform-deploy-staging terraform-deploy-production \
	terraform-destroy-staging terraform-destroy-production

SHELL := bash

PROJECT := validator-history-service-plus
TF      := terraform -chdir=terraform

# The Helm chart in infra/chart is deployed by the GitHub Actions workflows,
# not from this Makefile. This Makefile only owns Terraform.

define tf_init
	$(TF) init -reconfigure -backend-config="key=$(PROJECT)-$(1)-tfState"
	$(TF) workspace new $(1) || true
	$(TF) workspace select $(1)
endef

terraform-plan-staging:
	$(call tf_init,staging)
	$(TF) plan -var environment=staging
	rm -rf terraform/.terraform*

terraform-plan-production:
	$(call tf_init,production)
	$(TF) plan -var environment=production
	rm -rf terraform/.terraform*

terraform-deploy-staging:
	$(call tf_init,staging)
	$(TF) apply -var environment=staging
	rm -rf terraform/.terraform*

terraform-deploy-production:
	$(call tf_init,production)
	$(TF) apply -var environment=production
	rm -rf terraform/.terraform*

terraform-destroy-staging:
	$(call tf_init,staging)
	$(TF) destroy -var environment=staging
	rm -rf terraform/.terraform*

terraform-destroy-production:
	$(call tf_init,production)
	$(TF) destroy -var environment=production
	rm -rf terraform/.terraform*
