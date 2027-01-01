# /// script
# requires-python = ">=3.12"
# dependencies = ["PyYAML==6.0.3"]
# ///
"""Check the standalone and Argo Spark pod specs without a cluster."""

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
KEY = "cluster.cgood.dev/compute"
VOLUME = "spark-local-dir-1"


def check(source, app):
    spec = app["spec"]
    volume = {"name": VOLUME, "hostPath": {"path": "/srv/spark/nhl", "type": "Directory"}}
    if volume not in spec.get("volumes", []):
        raise SystemExit(f"{source} requires a pre-existing NVMe scratch directory")
    for role in ("driver", "executor"):
        pod = spec[role]
        if pod.get("nodeSelector", {}).get(KEY) != "true":
            raise SystemExit(f"{source} {role} requires the compute selector")
        toleration = {"key": KEY, "value": "true", "effect": "NoSchedule"}
        if toleration not in pod.get("tolerations", []):
            raise SystemExit(f"{source} {role} requires the compute toleration")
        mount = {"name": VOLUME, "mountPath": "/var/data/spark-local"}
        if mount not in pod.get("volumeMounts", []):
            raise SystemExit(f"{source} {role} requires the writable Spark local mount")


standalone = set()
for path in (ROOT / "spark/k8s").rglob("*.yaml"):
    app = yaml.safe_load(path.read_text())
    if app["kind"] == "SparkApplication":
        check(path.name, app)
        standalone.add(path)

checked = set()
for path in (ROOT / "workflows/templates").glob("*.yaml"):
    for template in yaml.safe_load(path.read_text())["spec"]["templates"]:
        raw = template.get("resource", {}).get("manifest", "")
        # Argo expands unquoted numeric parameters before parsing the inner YAML.
        app = yaml.safe_load(re.sub(r"{{[^{}]+}}", "1", raw))
        if app and app.get("kind") == "SparkApplication":
            check(path.name, app)
            checked.add(path.stem)

if not standalone or not {"silver-single-table", "tracking-ingest"} <= checked:
    raise SystemExit("Missing standalone Spark manifests or Argo submission templates")
print(f"Verified Spark placement for {len(standalone)} manifests and {len(checked)} templates")
