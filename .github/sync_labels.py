"""Create or update the GitHub labels listed in .github/labels.yml (run: make gh-labels).

Uses `gh api` (the REST API) rather than `gh label`, so it works with older gh versions.
"""

import subprocess
from pathlib import Path

import yaml

LABELS = Path(__file__).with_name("labels.yml")


def gh_api(method: str, path: str, fields: dict[str, str]) -> subprocess.CompletedProcess[str]:
    args = ["gh", "api", "-X", method, path]
    for key, value in fields.items():
        args += ["-f", f"{key}={value}"]
    return subprocess.run(args, capture_output=True, text=True, check=False)  # noqa: S603


def main() -> None:
    for label in yaml.safe_load(LABELS.read_text()):
        fields = {"color": label["color"], "description": label["description"]}
        created = gh_api("POST", "repos/{owner}/{repo}/labels", {"name": label["name"], **fields})
        if created.returncode == 0:
            print(f"created  {label['name']}")
            continue
        updated = gh_api("PATCH", f"repos/{{owner}}/{{repo}}/labels/{label['name']}", fields)
        if updated.returncode != 0:
            raise SystemExit(
                f"{label['name']}: {created.stderr.strip()} / {updated.stderr.strip()}"
            )
        print(f"updated  {label['name']}")


if __name__ == "__main__":
    main()
