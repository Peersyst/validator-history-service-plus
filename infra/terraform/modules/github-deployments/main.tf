locals {
  # One role per repo by default. With `environment` set you get one per
  # environment instead (Deployments-<project>-<env>), so each can be scoped to
  # its own namespace and resources and neither state owns the other's.
  role_name      = var.environment == null ? "Deployments-${var.project_name}" : "Deployments-${var.project_name}-${var.environment}"
  subject_filter = coalesce(var.subject_filter, "repo:${var.github_org}/${var.project_name}:*")

  # Name shared by the in-namespace Role and RoleBinding.
  k8s_role_name = var.environment == null ? "${var.project_name}-deployer" : "${var.project_name}-${var.environment}-deployer"
}

resource "aws_iam_role" "this" {
  name = local.role_name
  # The repo is always <org>/<project_name>: `environment` names the role, it
  # never becomes part of the trust subject.
  description = "GitHub Actions deployment role for ${var.github_org}/${var.project_name}${var.environment == null ? "" : " (${var.environment})"}"
  tags        = var.tags

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Action    = "sts:AssumeRoleWithWebIdentity"
        Principal = { Federated = var.github_oidc_provider_arn }
        Condition = {
          StringEquals = {
            "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          }
          StringLike = {
            "token.actions.githubusercontent.com:sub" = local.subject_filter
          }
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "this" {
  for_each = var.policies

  name   = "${local.role_name}-${each.key}"
  role   = aws_iam_role.this.id
  policy = each.value
}

# ---------------------------------------------------------------------------
# Cluster access (optional)
#
# Assuming the role is not enough to talk to Kubernetes: the cluster authorizes
# it separately, and helm/kubectl get `Unauthorized` from the API server until it
# does. This used to be manual — `eks/roles-segregation/setup-project-access.sh`
# hand-patched the aws-auth ConfigMap and applied a RoleBinding. EKS access
# entries do both through the AWS API, so it belongs here with the role.
#
# Opt-in: with `eks_cluster_name` unset nothing below is created and the module
# behaves exactly as before.
# ---------------------------------------------------------------------------

data "aws_eks_cluster" "this" {
  count = var.eks_cluster_name == null ? 0 : 1
  name  = var.eks_cluster_name
}

# The aws-auth entry's replacement: maps the IAM role to a cluster identity.
resource "aws_eks_access_entry" "this" {
  count = var.eks_cluster_name == null ? 0 : 1

  cluster_name  = var.eks_cluster_name
  principal_arn = aws_iam_role.this.arn
  type          = "STANDARD"
  tags          = var.tags

  # RBAC groups the identity also belongs to. The managed access policies cover
  # built-in resources only, so anything living in a CRD's own API group (a
  # SecretProviderClass, say) needs a Role bound to one of these groups.
  kubernetes_groups = var.eks_kubernetes_groups

  lifecycle {
    precondition {
      condition     = data.aws_eks_cluster.this[0].access_config[0].authentication_mode != "CONFIG_MAP"
      error_message = "Cluster authenticates by aws-auth ConfigMap only. Set its authentication_mode to API_AND_CONFIG_MAP first, or the access entry is created and then ignored."
    }
  }
}

# The RoleBinding's replacement: what the identity may actually do, and where.
resource "aws_eks_access_policy_association" "this" {
  count = var.eks_cluster_name == null ? 0 : 1

  cluster_name  = var.eks_cluster_name
  principal_arn = aws_iam_role.this.arn
  policy_arn    = var.eks_access_policy_arn

  access_scope {
    type       = length(var.eks_namespaces) == 0 ? "cluster" : "namespace"
    namespaces = length(var.eks_namespaces) == 0 ? null : var.eks_namespaces
  }

  depends_on = [aws_eks_access_entry.this]
}

# ---------------------------------------------------------------------------
# Namespace and in-namespace RBAC
#
# The managed access policy above covers Kubernetes' built-in resources, but not
# a CRD's own API group — a chart shipping a SecretProviderClass comes back
# `forbidden`. Rather than widen the grant to the aggregated `admin` ClusterRole,
# which hands over the whole namespace, this adds a Role with only the rules the
# pipeline is missing, and binds the deployer group to it.
#
# Created for each namespace in `eks_namespaces`. The pipeline's own identity
# cannot create these: RBAC's escalation prevention stops a principal granting
# permissions it does not already hold, so whoever runs terraform must be a
# cluster admin.
# ---------------------------------------------------------------------------

locals {
  # Namespaces get RBAC only when there is a group to bind to them.
  rbac_namespaces = length(var.eks_kubernetes_groups) == 0 ? toset([]) : var.eks_namespaces
}

resource "kubernetes_namespace" "this" {
  for_each = var.create_namespaces ? var.eks_namespaces : toset([])

  metadata {
    name   = each.value
    labels = var.namespace_labels
  }
}

resource "kubernetes_role" "deployer" {
  for_each = local.rbac_namespaces

  metadata {
    name      = local.k8s_role_name
    namespace = each.value
  }

  dynamic "rule" {
    for_each = var.eks_role_rules
    content {
      api_groups = rule.value.api_groups
      resources  = rule.value.resources
      verbs      = rule.value.verbs
    }
  }

  depends_on = [kubernetes_namespace.this]
}

resource "kubernetes_role_binding" "deployer" {
  for_each = local.rbac_namespaces

  metadata {
    name      = local.k8s_role_name
    namespace = each.value
  }

  dynamic "subject" {
    for_each = var.eks_kubernetes_groups
    content {
      kind      = "Group"
      name      = subject.value
      api_group = "rbac.authorization.k8s.io"
    }
  }

  role_ref {
    kind      = "Role"
    name      = kubernetes_role.deployer[each.key].metadata[0].name
    api_group = "rbac.authorization.k8s.io"
  }
}
