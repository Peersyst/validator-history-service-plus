# vhs-plus

Terraform infrastructure for the VHS+ observer on EKS.

Use Terraform 1.11 or later. This project includes the modules in `modules/`
from `Peersyst/peersyst-infra` revision `d3f9d0578f3b2b5efd3678054bff498547144910`.
Terraform does not need access to that repository.

Export `AWS_REGION` and `STATE_BUCKET` before running Make. Use a private,
versioned bucket. Terraform encrypts the state and locks it in S3.
Make stops if `STATE_BUCKET` is empty or unset.

For manual Helm deployments, skip the shared root. Terraform creates the
namespace and observer role without granting GitHub Actions deployment access.

To deploy through GitHub Actions, set `enable_github_actions = true` in both
`infra/terraform/terraform.tfvars` and `infra/terraform/shared/terraform.tfvars`.
Keep it set in both roots if you already use these permissions. Otherwise,
Terraform plans to remove the deployment role, EKS access, and CSI binding.

## Deploy / Destroy

Run from `infra/`. For GitHub Actions, set the GitHub OIDC provider and
repository trust in `terraform/shared/deployments.tf`. Run the shared targets
before the environment targets:

```bash
# GitHub Actions only
make terraform-plan-shared
make terraform-deploy-shared

make terraform-plan-staging
make terraform-plan-production

make terraform-deploy-staging
make terraform-deploy-production

make terraform-destroy-staging
make terraform-destroy-production
```

The shared state owns only the global GitHub deployment role and its EKS access,
tagged for `privatenet`. Each environment target selects its own Terraform
workspace and S3 backend key and owns that environment's namespace, secret, and
IRSA role.

## Variables

<!-- markdownlint-disable MD013 -->

| Name                | Default                          | Scope       | Description                                                      |
| ------------------- | -------------------------------- | ----------- | ---------------------------------------------------------------- |
| `region`            | `us-east-1`                      | All         | AWS region.                                                      |
| `environment`       | Required                         | Environment | Environment (`staging`, `production`). Passed from the Makefile. |
| `project_name`      | `vhs-plus`                       | All         | Short project name used in AWS and Kubernetes resource naming.   |
| `enable_github_actions` | `false` | All | Create the deployment role, EKS access, and CSI binding. |
| `github_repository` | `validator-history-service-plus` | Shared      | Repository name used for GitHub Actions OIDC trust.              |
| `eks_cluster_name`  | `peersyst-dev`                   | All         | EKS cluster hosting the observer pods.                           |

## Modules and resources

| File                        | Module                                          | Resource created                                                                                                                                                                             |
| --------------------------- | ----------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `secrets.tf`                | `modules/secret`             | Secrets `vhs-plus/staging/observer` and `vhs-plus/prod/observer` in Secrets Manager.                                                                                                         |
| `rds.tf`                    | `modules/rds`                | Production-only PostgreSQL RDS `vhs-plus-production` with initial database `vhs_plus`. Staging reuses the shared `peersyst-dev` RDS.                                                         |
| `irsa.tf`                   | `modules/irsa`               | IRSA role `IRSA-vhs-plus-<env>-observer`, scoped to the observer secret, bound to `observer-iamserviceaccount` in `vhs-plus-<env>`. Shared by the observer Deployment and the migration Job. |
| `shared/deployments.tf`     | `modules/github-deployments` | GitHub Actions OIDC role `Deployments-vhs-plus`, EKS access entry, and namespace-scoped `AmazonEKSAdminPolicy` association.                                                                  |
| `namespace.tf`              | `hashicorp/kubernetes`                          | Namespace `vhs-plus-<env>`, owned by the matching staging or production workspace.                                                                                                           |
| `rbac.tf`                   | `hashicorp/kubernetes`                          | Namespace-scoped RBAC allowing the GitHub deployment role to manage Secrets Store CSI `SecretProviderClass` resources.                                                                       |
| `main.tf`, `shared/main.tf` | None                                            | Providers, S3 backends, and default tags for their respective states.                                                                                                                        |

<!-- markdownlint-enable MD013 -->

Terraform creates the empty observer secret. Populate its JSON fields in
Secrets Manager before deployment. The keys are listed under
`observer.secretProviderClass.secrets` in `../chart/values/production.yaml`.
