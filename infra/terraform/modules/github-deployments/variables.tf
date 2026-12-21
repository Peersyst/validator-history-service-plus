# This is a terraform module, don't define variables here. They are passed from root module (check README.md)

variable "project_name" {
  description = "Project name (kebab-case). Used as the GitHub repo name (Peersyst/<project_name>) and in role/policy naming."
  type        = string
}

variable "environment" {
  description = "Environment this role serves. null (the default) creates one role for the whole repo, Deployments-<project>. Set it for one role per environment, Deployments-<project>-<env>, each scoped to its own resources. It never affects the trust subject, which always names the repo."
  type        = string
  default     = null
}

variable "github_org" {
  description = "GitHub organization that owns the repository."
  type        = string
  default     = "Peersyst"
}

variable "github_oidc_provider_arn" {
  description = "ARN of the GitHub Actions OIDC provider in this AWS account."
  type        = string
  default     = "arn:aws:iam::291847425310:oidc-provider/token.actions.githubusercontent.com"
}

variable "subject_filter" {
  description = "Value matched against token.actions.githubusercontent.com:sub. Defaults to any ref/env of repo:<org>/<project>. Use a stricter filter (e.g. repo:.../ref:refs/heads/main) to restrict who can deploy."
  type        = string
  default     = null
}

variable "policies" {
  description = "Map of inline policies to attach to the role. Key = short name (used in policy naming), value = policy JSON (use jsonencode in the caller)."
  type        = map(string)
  default     = {}
}

variable "tags" {
  description = "Additional tags applied to role and policies."
  type        = map(string)
  default     = {}
}

variable "eks_cluster_name" {
  description = "EKS cluster this role is authorized on. null (the default) creates the IAM role only and leaves cluster authorization to the caller, which is the historical behaviour."
  type        = string
  default     = null
}

variable "eks_namespaces" {
  description = "Namespaces the role may act in. Empty (with eks_cluster_name set) grants cluster-wide scope instead. Note a Namespace is a cluster-scoped object: a namespaced grant deliberately cannot create one, so namespaces must pre-exist."
  type        = set(string)
  default     = []
}

variable "eks_kubernetes_groups" {
  description = "Kubernetes RBAC groups the principal is placed in, on top of the managed access policy. Needed for custom resources: the managed policies do not reach a CRD's API group, so bind a Role for it to one of these groups."
  type        = set(string)
  default     = []
}

variable "eks_access_policy_arn" {
  description = "EKS access policy associated with the role. AmazonEKSAdminPolicy mirrors the `admin` ClusterRole a RoleBinding would grant; AmazonEKSEditPolicy is tighter but cannot manage RBAC objects."
  type        = string
  default     = "arn:aws:eks::aws:cluster-access-policy/AmazonEKSAdminPolicy"
}

variable "create_namespaces" {
  description = "Also create the namespaces in eks_namespaces. Set to false when something else owns them (import an existing one rather than applying over it)."
  type        = bool
  default     = true
}

variable "namespace_labels" {
  description = "Labels applied to the namespaces this module creates."
  type        = map(string)
  default     = {}
}

variable "eks_role_rules" {
  description = "Rules for the namespaced Role bound to eks_kubernetes_groups. These exist to cover what the managed access policy cannot reach — resources in a CRD's own API group — so keep them narrow instead of falling back to the aggregated `admin` ClusterRole. The default covers the Secrets Store CSI driver, which is what charts here use to mount Secrets Manager values."
  type = list(object({
    api_groups = list(string)
    resources  = list(string)
    verbs      = list(string)
  }))
  default = [
    {
      api_groups = ["secrets-store.csi.x-k8s.io"]
      resources  = ["secretproviderclasses"]
      verbs      = ["get", "list", "watch", "create", "update", "patch", "delete"]
    },
    {
      api_groups = ["secrets-store.csi.x-k8s.io"]
      resources  = ["secretproviderclasspodstatuses"]
      verbs      = ["get", "list", "watch"]
    },
  ]
}
