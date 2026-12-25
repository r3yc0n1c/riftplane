#!/usr/bin/env python3
"""Validate RiftPlane Grafana dashboards.

Checks:
1. Every *.json file in deploy/grafana/dashboards/ is valid JSON.
2. Each dashboard has a unique, non-empty `uid`.
3. Every panel/target references a provisioned datasource (`Prometheus` or `Tempo`).
4. With --prometheus-url, evaluates every PromQL `expr` against live Prometheus
   `/api/v1/query` and asserts HTTP 200 with `status == "success"`.
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ALLOWED_DATASOURCE_UIDS = {"prometheus", "tempo"}
ALLOWED_DATASOURCE_TYPES = {"prometheus", "tempo"}
DASHBOARDS_DIR = Path(__file__).resolve().parent.parent / "deploy" / "grafana" / "dashboards"


def iter_panels(panels: list[dict]) -> list[dict]:
    found: list[dict] = []
    for panel in panels:
        if panel.get("type") == "row" and isinstance(panel.get("panels"), list):
            found.extend(iter_panels(panel["panels"]))
        else:
            found.append(panel)
    return found


def check_datasource(ds: object, context: str, errors: list[str]) -> str | None:
    if ds is None:
        return None
    if isinstance(ds, str):
        if ds.lower() not in ALLOWED_DATASOURCE_UIDS:
            errors.append(f"{context}: unprovisioned datasource {ds!r}")
            return None
        return ds.lower()
    if isinstance(ds, dict):
        uid = str(ds.get("uid", "")).lower()
        dtype = str(ds.get("type", "")).lower()
        if uid not in ALLOWED_DATASOURCE_UIDS or (dtype and dtype not in ALLOWED_DATASOURCE_TYPES):
            errors.append(f"{context}: unprovisioned datasource {ds!r}")
            return None
        return uid
    errors.append(f"{context}: invalid datasource {ds!r}")
    return None


def eval_promql(prom_url: str, expr: str, timeout: float = 10.0) -> tuple[bool, str]:
    qs = urllib.parse.urlencode({"query": expr})
    url = f"{prom_url.rstrip('/')}/api/v1/query?{qs}"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            if resp.status != 200:
                return False, f"HTTP {resp.status}"
            if body.get("status") != "success":
                return False, f"status={body.get('status')} error={body.get('error')}"
            return True, "ok"
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")[:200]
        return False, f"HTTP {exc.code}: {detail}"
    except Exception as exc:  # pragma: no cover - network error path
        return False, str(exc)


def validate(dashboards_dir: Path, prometheus_url: str | None = None) -> tuple[int, list[str], list[str]]:
    errors: list[str] = []
    summaries: list[str] = []
    seen_uids: dict[str, str] = {}
    expr_count = 0

    files = sorted(dashboards_dir.glob("*.json"))
    if not files:
        return 1, [f"no dashboard JSON files found in {dashboards_dir}"], summaries

    for path in files:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            errors.append(f"{path.name}: invalid JSON: {exc}")
            continue

        uid = data.get("uid")
        if not isinstance(uid, str) or not uid.strip():
            errors.append(f"{path.name}: missing or empty uid")
        elif uid in seen_uids:
            errors.append(f"{path.name}: duplicate uid {uid!r} (already used by {seen_uids[uid]})")
        else:
            seen_uids[uid] = path.name

        panels = iter_panels(data.get("panels", []))
        if not panels:
            errors.append(f"{path.name}: no panels defined")
            continue

        file_exprs = 0
        for panel in panels:
            pid = f"{path.name} panel {panel.get('id', '?')} ({panel.get('title', 'untitled')})"
            p_ds = check_datasource(panel.get("datasource"), pid, errors)
            targets = panel.get("targets", [])
            for idx, target in enumerate(targets):
                t_ctx = f"{pid} target[{idx}]"
                t_ds = check_datasource(target.get("datasource"), t_ctx, errors) or p_ds
                if t_ds is None:
                    errors.append(f"{t_ctx}: missing datasource reference")
                expr = target.get("expr")
                if t_ds == "prometheus":
                    if not isinstance(expr, str) or not expr.strip():
                        errors.append(f"{t_ctx}: empty PromQL expr")
                        continue
                    file_exprs += 1
                    expr_count += 1
                    if prometheus_url:
                        ok, msg = eval_promql(prometheus_url, expr)
                        if not ok:
                            errors.append(f"{t_ctx}: PromQL failed ({msg}): {expr}")

        summaries.append(f"{path.name}: uid={uid} panels={len(panels)} promql={file_exprs}")

    if not errors:
        summaries.append(f"TOTAL: dashboards={len(files)} promql={expr_count} mode={'live' if prometheus_url else 'offline'}")
    return (1 if errors else 0), errors, summaries


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate RiftPlane Grafana dashboards")
    parser.add_argument("--dir", type=Path, default=DASHBOARDS_DIR, help="Path to dashboards directory")
    parser.add_argument("--prometheus-url", default=None, help="Live Prometheus base URL (e.g. http://localhost:9091)")
    args = parser.parse_args()

    code, errors, summaries = validate(args.dir, args.prometheus_url)
    for line in summaries:
        print(line)
    for err in errors:
        print(f"ERROR: {err}", file=sys.stderr)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
