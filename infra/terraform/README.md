# validator-history-service-plus

Terraform infrastructure for the VHS+ observer on EKS.

Modules are sourced from the private repository
[`Peersyst/peersyst-infra`](https://github.com/Peersyst/peersyst-infra) under
`tf-modules/*` via `git::ssh://` references pinned to `main`. Running
`terraform init` requires SSH access to that repository.

## Deploy / Destroy

Run from `infra/`:

```bash
make terraform-plan-staging
make terraform-plan-production

make terraform-deploy-staging
make terraform-deploy-production

make terraform-destroy-staging
make terraform-destroy-production
```

Each target selects its own Terraform workspace and S3 backend key, so staging
and production live in completely separate state files.

## Variables

| Name | Default | Description |
|---|---|---|
| `region` | `us-east-1` | AWS region. |
| `environment` | — | Environment (`staging`, `production`). Passed from the Makefile. |
| `project_name` | `validator-history-service-plus` | Project / repo name. Used in resource naming. The Kubernetes namespace is the short form `vhs-plus-<env>`. |
| `eks_cluster_name` | `peersyst-dev` | EKS cluster hosting the observer pods. |

## Modules and resources

| File | Module | Resource created |
|---|---|---|
| `secrets.tf` | `peersyst-infra//tf-modules/secret` | Secret `validator-history-service-plus/<env>/observer` in Secrets Manager. |
| `secrets.tf` | `peersyst-infra//tf-modules/secret` | Secret `validator-history-service-plus/<env>/migrations` in Secrets Manager. |
| `irsa.tf` | `peersyst-infra//tf-modules/irsa` | IRSA role `IRSA-validator-history-service-plus-<env>-observer`, scoped to the observer secret, bound to `observer-iamserviceaccount` in `vhs-plus-<env>`. |
| `irsa.tf` | `peersyst-infra//tf-modules/irsa` | IRSA role `IRSA-validator-history-service-plus-<env>-migrations`, scoped to the migrations secret, bound to `migrations-iamserviceaccount` in `vhs-plus-<env>`. |
| `deployments.tf` | `peersyst-infra//tf-modules/github-deployments` | GitHub Actions OIDC role `Deployments-validator-history-service-plus` with secrets-read + `eks:DescribeCluster` policies. |
| `main.tf` | — | AWS provider, S3 backend, default tags. |

Secret values are never managed here. Terraform creates the empty Secrets
Manager objects; populate them out-of-band following `docs/deployment.md`.

Not managed here: the `vhs-plus-<env>` namespace, its `regcred` registry
secret, cluster RBAC for the deployment role, and the PostgreSQL database and
roles. Staging reuses the shared PostgreSQL instance. See the infrastructure
checklist in `docs/deployment.md`.
