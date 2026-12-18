# Phase 0 Cluster Implementation Notes

- **Topology:** 3-node `k3d` (`1 server + 2 agents`) managed in `infra/tofu/cluster/main.tf` with Flannel, default network policies, Traefik, ServiceLB, and `kube-proxy` disabled.
- **Mount & BPF Isolation:** Cluster created with `K3D_FIX_MOUNTS=1` and no shared host `/sys/fs/bpf` volume. Each `k3d-riftplane-(server|agent)-*` container mounts an isolated `bpffs` (`mount bpffs /sys/fs/bpf -t bpf && mount --make-shared /sys/fs/bpf`) before Cilium installs.
- **Cilium Helm Config:** `kubeProxyReplacement=true`, `socketLB.enabled=true`, `cgroup.autoMount.enabled=false`, `cgroup.hostRoot="/sys/fs/cgroup"`, `bpf.hostLegacyRouting=true`, `ipam.operator.clusterPoolIPv4PodCIDRList=["10.42.0.0/16"]`, and `k8sServiceHost` resolved dynamically via `data.external.server_ip`.
- **DNS:** Static `infra/tofu/cluster/resolv.conf` (`1.1.1.1`, `8.8.8.8`) bind-mounted read-only into all nodes and passed via `--k3s-arg "--kubelet-arg=resolv-conf=/etc/k3d-resolv.conf@all"`.
