# RCA-002: CoreDNS Timeout via Docker Bridge DNS

- **Ticket / Phase:** `RP-002` (Phase 0)
- **Date:** 2026-12-18
- **Symptom:** Internal cluster DNS (`kubernetes.default.svc.cluster.local`) resolved, but external DNS (`github.com`) timed out, leaving `riftplane-root` in `Unknown` / `ComparisonError`.
- **Diagnostic Signals:** `coredns` logs showed `read udp ...->172.18.0.1:53: i/o timeout`; `kubectl run net-check` proved `nslookup github.com 1.1.1.1` succeeded from pods.
- **Root Cause:** `k3d` nodes inherited Docker's bridge resolver (`172.18.0.1:53`) in `/etc/resolv.conf`, which CoreDNS's `forward . /etc/resolv.conf` used and timed out on.
- **Rejected Workarounds:** Manual `kubectl edit cm coredns` (drifts on cluster recreate).
- **Declarative Fix:** Added `infra/tofu/cluster/resolv.conf` (`1.1.1.1`, `8.8.8.8`), mounted it into all `k3d` nodes with `--kubelet-arg=resolv-conf=/etc/k3d-resolv.conf@all`, resolved `k8sServiceHost` dynamically via `data.external.server_ip`, and pinned `ipam.operator.clusterPoolIPv4PodCIDRList=["10.42.0.0/16"]`.
- **Verification:** `kubectl run dns-ext` resolved `github.com` and `wget --spider https://github.com` succeeded; `riftplane-root` synced (`Synced`/`Healthy`) with `riftplane-meta` in `riftplane`.
- **Interview Takeaway:** In nested Docker Kubernetes clusters, inject an explicit `--resolv-conf` into kubelet so CoreDNS doesn't inherit Docker's non-routable bridge DNS.
