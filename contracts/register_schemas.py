"""Register each topic's value schema and set its compatibility mode (P01 step 8).

Reads infra/docker/kafka/topics.yaml. For each topic: PUT /config/<topic>-value with its
compatibility mode, then POST the schema to /subjects/<topic>-value/versions. The registry
checks compatibility on POST, so an incompatible change is refused here, before any producer
can use it. Producers run with auto.register.schemas=false (blueprint §4.2).

Run: make schemas   (needs the core stack up)
"""

import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
REGISTRY = os.environ.get("TESSERA_SCHEMA_REGISTRY_URL", "http://localhost:8081")
CONTENT_TYPE = {"Content-Type": "application/vnd.schemaregistry.v1+json"}


def call(method: str, path: str, body: dict[str, str]) -> dict[str, object]:
    req = urllib.request.Request(  # noqa: S310  (local registry URL)
        REGISTRY + path, data=json.dumps(body).encode(), method=method, headers=CONTENT_TYPE
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:  # noqa: S310
            result: dict[str, object] = json.loads(resp.read())
            return result
    except urllib.error.HTTPError as e:
        sys.exit(f"{method} {path} failed: HTTP {e.code} {e.read().decode()}")


def main() -> None:
    topics = yaml.safe_load((ROOT / "infra/docker/kafka/topics.yaml").read_text())["topics"]
    for t in topics:
        subject = f"{t['name']}-value"
        schema = (ROOT / t["schema"]).read_text()
        call("PUT", f"/config/{subject}", {"compatibility": t["compatibility"]})
        reg = call("POST", f"/subjects/{subject}/versions", {"schema": schema})
        print(f"{subject}: schema id {reg['id']}, compatibility {t['compatibility']}")


if __name__ == "__main__":
    main()
