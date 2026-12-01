variable "cluster_name" {
  description = "Name of the local k3d cluster."
  type        = string
  default     = "riftplane"
}

variable "k3s_image" {
  description = "k3s node image used by k3d."
  type        = string
  default     = "rancher/k3s:v1.35.5-k3s1"
}

variable "servers" {
  description = "Number of k3s server nodes."
  type        = number
  default     = 1
}

variable "agents" {
  description = "Number of k3s agent nodes."
  type        = number
  default     = 2
}

variable "api_port" {
  description = "Host port exposed for the Kubernetes API server."
  type        = number
  default     = 6443
}
