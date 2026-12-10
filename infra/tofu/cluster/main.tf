resource "null_resource" "k3d_cluster" {
  triggers = {
    cluster_name = var.cluster_name
  }

  provisioner "local-exec" {
    command = <<-EOT
      set -euo pipefail
      if ! k3d cluster list "${self.triggers.cluster_name}" >/dev/null 2>&1; then
        k3d cluster create "${self.triggers.cluster_name}" \
          --servers 1 \
          --agents 2 \
          --port "8080:80@loadbalancer" \
          --port "9090:9090@loadbalancer" \
          --volume "/sys/fs/bpf:/sys/fs/bpf@all" \
          --k3s-arg "--flannel-backend=none@server:*" \
          --k3s-arg "--disable-network-policy@server:*" \
          --k3s-arg "--disable=traefik@server:*" \
          --k3s-arg "--disable=servicelb@server:*" \
          --k3s-arg "--disable-kube-proxy@server:*" \
          --wait
      fi
      k3d kubeconfig write "${self.triggers.cluster_name}" -o "${path.module}/.kubeconfig"
    EOT
  }

  provisioner "local-exec" {
    when    = destroy
    command = <<-EOT
      k3d cluster delete "${self.triggers.cluster_name}" || true
      rm -f "${path.module}/.kubeconfig"
    EOT
  }
}

resource "helm_release" "cilium" {
  depends_on = [null_resource.k3d_cluster]

  name       = "cilium"
  repository = "https://helm.cilium.io/"
  chart      = "cilium"
  version    = var.cilium_version
  namespace  = "kube-system"
  wait       = true
  timeout    = 300

  set {
    name  = "kubeProxyReplacement"
    value = "true"
  }

  set {
    name  = "k8sServiceHost"
    value = "k3d-${var.cluster_name}-server-0"
  }

  set {
    name  = "k8sServicePort"
    value = "6443"
  }

  set {
    name  = "hubble.enabled"
    value = "true"
  }

  set {
    name  = "hubble.relay.enabled"
    value = "true"
  }

  set {
    name  = "hubble.ui.enabled"
    value = "true"
  }

  set {
    name  = "operator.replicas"
    value = "1"
  }

  set {
    name  = "cgroup.autoMount.enabled"
    value = "false"
  }

  set {
    name  = "cgroup.hostRoot"
    value = "/sys/fs/cgroup"
  }

  set {
    name  = "bpf.hostLegacyRouting"
    value = "true"
  }
}
