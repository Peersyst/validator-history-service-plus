# vhs-plus

Terraform infrastructure for the VHS+ observer on EKS.

Modules are sourced from the private repository
[`Peersyst/peersyst-infra`](https://github.com/Peersyst/peersyst-infra) under
`tf-modules/*` via `git::ssh://` references pinned to `main`. Running
`terraform init` requires SSH access to that repository.

## Deploy / Destroy

Run from `infra/`. Plan and apply the shared root before either environment:

```bash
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
| `github_repository` | `validator-history-service-plus` | Shared      | Repository name used for GitHub Actions OIDC trust.              |
| `eks_cluster_name`  | `peersyst-dev`                   | All         | EKS cluster hosting the observer pods.                           |

## Modules and resources

| File                        | Module                                          | Resource created                                                                                                                                                                             |
| --------------------------- | ----------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `secrets.tf`                | `peersyst-infra//tf-modules/secret`             | Secrets `vhs-plus/staging/observer` and `vhs-plus/prod/observer` in Secrets Manager.                                                                                                         |
| `rds.tf`                    | `peersyst-infra//tf-modules/rds`                | Production-only PostgreSQL RDS `vhs-plus-production` with initial database `vhs_plus`. Staging reuses the shared `peersyst-dev` RDS.                                                         |
| `irsa.tf`                   | `peersyst-infra//tf-modules/irsa`               | IRSA role `IRSA-vhs-plus-<env>-observer`, scoped to the observer secret, bound to `observer-iamserviceaccount` in `vhs-plus-<env>`. Shared by the observer Deployment and the migration Job. |
| `shared/deployments.tf`     | `peersyst-infra//tf-modules/github-deployments` | GitHub Actions OIDC role `Deployments-vhs-plus`, EKS access entry, and namespace-scoped `AmazonEKSAdminPolicy` association.                                                                  |
| `namespace.tf`              | `hashicorp/kubernetes`                          | Namespace `vhs-plus-<env>`, owned by the matching staging or production workspace.                                                                                                           |
| `rbac.tf`                   | `hashicorp/kubernetes`                          | Namespace-scoped RBAC allowing the GitHub deployment role to manage Secrets Store CSI `SecretProviderClass` resources.                                                                       |
| `main.tf`, `shared/main.tf` | None                                            | Providers, S3 backends, and default tags for their respective states.                                                                                                                        |

<!-- markdownlint-enable MD013 -->

Secret values are never managed here. Terraform creates the empty Secrets
Manager objects; populate them out-of-band following `docs/deployment.md`.
