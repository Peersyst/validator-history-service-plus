resource "kubernetes_role_binding_v1" "deployment_csi" {
  metadata {
    name      = "${var.project_name}-deployments-csi"
    namespace = kubernetes_namespace_v1.deployment.metadata[0].name
  }

  subject {
    kind      = "Group"
    name      = "${var.project_name}-deployments"
    api_group = "rbac.authorization.k8s.io"
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "ClusterRole"
    name      = "secretproviderclasses-admin-role"
  }
}
