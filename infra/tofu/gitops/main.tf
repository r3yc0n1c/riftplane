resource "helm_release" "argocd" {
  name             = "argocd"
  repository       = "https://argoproj.github.io/argo-helm"
  chart            = "argo-cd"
  version          = "7.7.10"
  namespace        = "argocd"
  create_namespace = true
  wait             = true
  timeout          = 300

  values = [
    yamlencode({
      global = {
        domain = "argocd.riftplane.local"
      }
      crds = {
        install = true
      }
      configs = {
        params = {
          "server.insecure" = true
        }
      }
      controller = {
        replicas = 1
        resources = {
          requests = {
            cpu    = "100m"
            memory = "256Mi"
          }
          limits = {
            memory = "512Mi"
          }
        }
      }
      server = {
        replicas = 1
        resources = {
          requests = {
            cpu    = "50m"
            memory = "128Mi"
          }
          limits = {
            memory = "256Mi"
          }
        }
      }
      repoServer = {
        replicas = 1
        resources = {
          requests = {
            cpu    = "50m"
            memory = "128Mi"
          }
          limits = {
            memory = "256Mi"
          }
        }
      }
      applicationSet = {
        enabled = false
      }
      notifications = {
        enabled = false
      }
      dex = {
        enabled = false
      }
      redis-ha = {
        enabled = false
      }
      redis = {
        enabled = true
        resources = {
          requests = {
            cpu    = "50m"
            memory = "64Mi"
          }
          limits = {
            memory = "128Mi"
          }
        }
      }
    })
  ]
}

resource "null_resource" "root_app" {
  depends_on = [helm_release.argocd]

  triggers = {
    manifest_sha256 = filesha256("${path.module}/../../../deploy/argocd/root-app.yaml")
  }

  provisioner "local-exec" {
    command = "KUBECONFIG=${path.module}/../cluster/.kubeconfig kubectl apply -f ${path.module}/../../../deploy/argocd/root-app.yaml"
  }
}
