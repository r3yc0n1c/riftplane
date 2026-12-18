# RCA-001: k3d Multi-Node Cilium bpffs Collision

- **Ticket / Phase:** `RP-001` / `RP-002` (Phase 0)
- **Date:** 2026-12-18
- **Symptom:** `cilium` DaemonSet pods ran, but `coredns`, `hubble-relay`, `argocd-repo-server`, and `argocd-server` failed HTTP readiness probes (`context deadline exceeded`) and pod-to-service dials (`dial tcp 10.43.0.1:443: i/o timeout`).
- **Diagnostic Signals:** `kubectl logs -n kube-system cilium-*` showed `Detected unexpected endpoint BPF program removal` and `Updated link /sys/fs/bpf/cilium/socketlb/...`.
- **Root Cause:** Mounting `--volume "/sys/fs/bpf:/sys/fs/bpf@all"` shared one host `bpffs` across all 3 `k3d` container nodes, so the 3 `cilium-agent` instances clobbered each other's endpoint BPF programs.
- **Rejected Workarounds:** Dropping to 1 node (breaks multi-node chaos/eBPF testing) or disabling `socketLB` (breaks `kubeProxyReplacement` parity).
- **Declarative Fix:** Removed the shared `/sys/fs/bpf` mount in `infra/tofu/cluster/main.tf`, set `K3D_FIX_MOUNTS=1`, mounted an isolated `bpffs` per node (`mount bpffs /sys/fs/bpf -t bpf && mount --make-shared /sys/fs/bpf`), and set `cgroup.autoMount.enabled=false` + `cgroup.hostRoot="/sys/fs/cgroup"`.
- **Verification:** `cilium status --wait` OK; all `kube-system` and `argocd` pods `1/1 Running` with `0` restarts.
- **Interview Takeaway:** Never share `/sys/fs/bpf` across nested container nodes; each node needs its own `bpffs` mount namespace so `cilium-agent` instances don't overwrite each other's eBPF maps.
