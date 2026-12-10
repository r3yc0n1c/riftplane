variable "cluster_name" {
  description = "Name of the k3d cluster."
  type        = string
  default     = "riftplane"
}

variable "cilium_version" {
  description = "Cilium Helm chart version."
  type        = string
  default     = "1.16.5"
}
