# RCA-NNN: <Short Technical Title>

- **Ticket / Phase:** `RP-XXX` (Phase N)
- **Date:** YYYY-MM-DD
- **Symptom:** What failed externally and what stayed healthy (the contrast that narrowed the blast radius).
- **Diagnostic Signals:** The exact 2–3 commands and outputs that isolated the layer.
- **Root Cause:** One crisp paragraph explaining the underlying kernel/network/protocol mechanism.
- **Rejected Workarounds:** What band-aids we explicitly refused (e.g., dropping to 1 node or disabling `socketLB`) and *why*.
- **Declarative Fix:** Exact IaC/code change applied with zero manual drift.
- **Verification:** Commands and outputs proving resolution.
- **Interview Takeaway:** 1–2 sentences summarizing the systems principle (e.g., container mount namespace isolation for `bpffs`, or kubelet `--resolv-conf` injection in nested Docker clusters).