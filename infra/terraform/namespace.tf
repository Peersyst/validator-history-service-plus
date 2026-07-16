resource "kubernetes_namespace_v1" "deployment" {
  metadata {
    name = "${var.project_name}-${var.environment}"
  }
}
