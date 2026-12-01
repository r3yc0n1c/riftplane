variable "kubeconfig_path" {
  description = "Path to the k3d cluster kubeconfig."
  type        = string
  default     = "../.kube/config"
}

variable "cilium_version" {
  description = "Cilium Helm chart version."
  type        = string
  default     = "1.20.3"
}

variable "k8s_service_host" {
  description = "In-cluster Kubernetes API server hostname for Cilium kube-proxy replacement."
  type        = string
  default     = "k3d-riftplane-server-0"
}

variable "k8s_service_port" {
  description = "In-cluster Kubernetes API server port."
  type        = number
  default     = 6443
}
