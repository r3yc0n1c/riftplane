# ADR-004: 3-Node k3d Cluster with Cilium eBPF Replacing kube-proxy
- **Status:** Accepted
- **Context:** Local chaos engineering (`tc netem`) and eBPF telemetry require a real multi-node Kubernetes control plane on native Ubuntu Linux without heavy VM overhead.
- **Decision:** Provision a 3-node `k3d` cluster (`1 server + 2 agents`) via OpenTofu with Flannel, default network policies, Traefik, ServiceLB, and `kube-proxy` disabled so Cilium eBPF owns CNI, service load-balancing, and Hubble observability.
- **Consequences:** Mirrors production eBPF networking under ~3 GB baseline cluster RAM. Requires careful Linux kernel cgroup v2 and BPF filesystem mount alignment during cluster bootstrap.
- **References:** See [phase-0-cluster.md](../plans/phase-0-cluster.md) for implementation details and [docs/rca/](../rca/) for cluster/DNS incident RCAs.
