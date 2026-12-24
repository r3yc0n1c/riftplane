resource "null_resource" "k3d_cluster" {
  triggers = {
    cluster_name = var.cluster_name
  }

  provisioner "local-exec" {
    command = <<-EOT
      set -euo pipefail
      if ! k3d cluster list "${self.triggers.cluster_name}" >/dev/null 2>&1; then
        K3D_FIX_MOUNTS=1 k3d cluster create "${self.triggers.cluster_name}" \
          --servers 1 \
          --agents 2 \
          --port "8080:80@loadbalancer" \
          --port "9090:9090@loadbalancer" \
          --volume "${abspath(path.module)}/resolv.conf:/etc/k3d-resolv.conf:ro@all" \
          --k3s-arg "--kubelet-arg=resolv-conf=/etc/k3d-resolv.conf@all" \
          --k3s-arg "--flannel-backend=none@server:*" \
          --k3s-arg "--disable-network-policy@server:*" \
          --k3s-arg "--disable=traefik@server:*" \
          --k3s-arg "--disable=servicelb@server:*" \
          --k3s-arg "--disable-kube-proxy@server:*" \
          --wait
      fi
      for node in $(docker ps --format '{{.Names}}' --filter "name=^k3d-${self.triggers.cluster_name}-(server|agent)-"); do
        docker exec "$node" sh -c 'mountpoint -q /sys/fs/bpf || (mount bpffs /sys/fs/bpf -t bpf && mount --make-shared /sys/fs/bpf)'
      done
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

data "external" "server_ip" {
  depends_on = [null_resource.k3d_cluster]
  program = [
    "sh", "-c",
    "ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' k3d-${var.cluster_name}-server-0 2>/dev/null || true); printf '{\"ip\":\"%s\"}' \"$ip\""
  ]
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
    name  = "socketLB.enabled"
    value = "true"
  }

  set {
    name  = "k8sServiceHost"
    value = data.external.server_ip.result.ip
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

  set {
    name  = "ipam.operator.clusterPoolIPv4PodCIDRList[0]"
    value = "10.42.0.0/16"
  }

  set {
    name  = "prometheus.enabled"
    value = "true"
  }

  set {
    name  = "hubble.metrics.enabled"
    value = "{dns,drop,tcp,flow,icmp,httpV2:exemplars=true;labelsContext=source_ip\\,source_namespace\\,source_workload\\,destination_ip\\,destination_namespace\\,destination_workload\\,traffic_direction}"
  }
}
