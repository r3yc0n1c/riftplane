locals {
  kubeconfig_path = abspath("${path.module}/../.kube/config")
  config_path     = abspath("${path.module}/.generated/k3d-config.yaml")
}

resource "local_file" "k3d_config" {
  filename = local.config_path
  content = templatefile("${path.module}/templates/k3d-config.yaml.tftpl", {
    cluster_name = var.cluster_name
    servers      = var.servers
    agents       = var.agents
    k3s_image    = var.k3s_image
    api_port     = var.api_port
  })
}

resource "terraform_data" "k3d_cluster" {
  depends_on = [local_file.k3d_config]

  input = {
    cluster_name    = var.cluster_name
    kubeconfig_path = local.kubeconfig_path
    config_path     = local_file.k3d_config.filename
  }

  triggers_replace = [
    local_file.k3d_config.content_sha256,
  ]

  provisioner "local-exec" {
    interpreter = ["bash", "-euo", "pipefail", "-c"]
    command     = <<-EOT
      mkdir -p "$(dirname "${self.input.kubeconfig_path}")"
      if ! k3d cluster list "${self.input.cluster_name}" >/dev/null 2>&1; then
        k3d cluster create --config "${self.input.config_path}"
      fi
      # Ensure isolated shared bpffs per node for Cilium eBPF maps and mounts.
      for node in $(k3d node list -o json | python3 -c "import json,sys; print(' '.join(n['name'] for n in json.load(sys.stdin) if n.get('cluster') == '${self.input.cluster_name}' and n.get('role') in ('server','agent')))"); do
        docker exec "$node" sh -c 'mountpoint -q /sys/fs/bpf || mount -t bpf bpf /sys/fs/bpf; mount --make-shared /sys/fs/bpf'
      done
      k3d kubeconfig get "${self.input.cluster_name}" > "${self.input.kubeconfig_path}"
      chmod 600 "${self.input.kubeconfig_path}"
    EOT
  }

  provisioner "local-exec" {
    when        = destroy
    interpreter = ["bash", "-euo", "pipefail", "-c"]
    command     = <<-EOT
      k3d cluster delete "${self.input.cluster_name}" >/dev/null 2>&1 || true
      rm -f "${self.input.kubeconfig_path}"
    EOT
  }
}
