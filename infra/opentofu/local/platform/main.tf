provider "helm" {
  kubernetes {
    config_path = abspath("${path.module}/${var.kubeconfig_path}")
  }
}

resource "helm_release" "cilium" {
  name       = "cilium"
  repository = "https://helm.cilium.io/"
  chart      = "cilium"
  version    = var.cilium_version
  namespace  = "kube-system"

  wait    = true
  timeout = 300

  values = [
    templatefile("${path.module}/values/cilium.yaml.tftpl", {
      k8s_service_host = var.k8s_service_host
      k8s_service_port = var.k8s_service_port
    })
  ]
}
