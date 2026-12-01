output "cluster_name" {
  value = var.cluster_name
}

output "kubeconfig_path" {
  value = local.kubeconfig_path
}

output "k8s_service_host" {
  value = "k3d-${var.cluster_name}-server-0"
}

output "k8s_service_port" {
  value = var.api_port
}
