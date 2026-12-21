.PHONY: terraform-plan-shared terraform-deploy-shared \
	terraform-plan-staging terraform-plan-production \
	terraform-deploy-staging terraform-deploy-production \
	terraform-destroy-staging terraform-destroy-production

SHELL := bash

PROJECT   := vhs-plus
TF        := terraform -chdir=terraform
SHARED_TF := terraform -chdir=terraform/shared
TF_BUCKET := -backend-config="bucket=$${STATE_BUCKET:?Set STATE_BUCKET}"

# The Helm chart in infra/chart is deployed by the GitHub Actions workflows,
# not from this Makefile. This Makefile only owns Terraform.

define tf_init
	$(TF) init -reconfigure $(TF_BUCKET) -backend-config="key=$(PROJECT)-$(1)-tfState"
	$(TF) workspace new $(1) || true
	$(TF) workspace select $(1)
endef

define tf_init_shared
	$(SHARED_TF) init -reconfigure $(TF_BUCKET) -backend-config="key=$(PROJECT)-shared-tfState"
	$(SHARED_TF) workspace new shared || true
	$(SHARED_TF) workspace select shared
endef

terraform-plan-shared:
	$(call tf_init_shared)
	$(SHARED_TF) plan
	rm -rf terraform/shared/.terraform*

terraform-deploy-shared:
	$(call tf_init_shared)
	$(SHARED_TF) apply
	rm -rf terraform/shared/.terraform*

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
