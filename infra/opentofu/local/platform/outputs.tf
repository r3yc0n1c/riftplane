output "cilium_version" {
  value = helm_release.cilium.version
}

output "cilium_status" {
  value = helm_release.cilium.status
}
