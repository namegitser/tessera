"""Local stand-in for Slack/PagerDuty/email (P12 §10): logs every Alertmanager webhook and keeps
the last 100 at GET /. Routing is testable end to end without any external account."""

import json
from collections import deque
from http.server import BaseHTTPRequestHandler, HTTPServer

SEEN: deque[dict[str, object]] = deque(maxlen=100)


class Handler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802 (http.server API)
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
        for a in body.get("alerts", []):
            entry = {
                "receiver": self.path.strip("/"),
                "status": a.get("status"),
                "alertname": a["labels"].get("alertname"),
                "severity": a["labels"].get("severity"),
                "summary": a.get("annotations", {}).get("summary"),
                "runbook_url": a.get("annotations", {}).get("runbook_url"),
            }
            SEEN.append(entry)
            print(json.dumps(entry), flush=True)
        self.send_response(200)
        self.end_headers()

    def do_GET(self) -> None:  # noqa: N802
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(list(SEEN), indent=1).encode())


HTTPServer(("0.0.0.0", 8080), Handler).serve_forever()  # noqa: S104 (inside its container)
