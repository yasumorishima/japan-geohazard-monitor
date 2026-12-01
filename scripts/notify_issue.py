"""Post pipeline notices to one rolling GitHub issue (replaces Discord).

Every notice becomes a comment on the open issue titled "Pipeline notices"
(label pipeline-notice); if none is open, the issue is created. Nothing is
closed automatically: whoever handles the notices closes the issue, and the
next notice opens a fresh one.

Needs GH_TOKEN (or GITHUB_TOKEN) with issues: write and GITHUB_REPOSITORY,
both present in GitHub Actions. Without them it does nothing. Never raises:
a notice must not fail the step that sends it.

CLI:
  python3 scripts/notify_issue.py --discord-json '<Discord webhook payload>'
  python3 scripts/notify_issue.py --title TITLE < body.md
"""
from __future__ import annotations

import json
import os
import sys
import urllib.parse
import urllib.request

ISSUE_TITLE = "Pipeline notices"
LABEL = "pipeline-notice"
API = "https://api.github.com"


def _req(method: str, path: str, data: dict | None = None):
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN", "")
    req = urllib.request.Request(
        API + path, method=method,
        data=json.dumps(data).encode() if data is not None else None,
        headers={
            "Authorization": "Bearer " + token,
            "Accept": "application/vnd.github+json",
            "Content-Type": "application/json",
            "User-Agent": "geohazard-notify-issue/1.0",
        },
    )
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def post(title: str, body: str) -> bool:
    """Comment (or open the issue) with '## title' + body. True on success."""
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    if not repo or not (os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")):
        print("notify_issue: no token / repository; notice not posted:", title)
        return False
    run = os.environ.get("GITHUB_RUN_ID")
    text = f"## {title}\n\n{body.strip()}\n"
    if run:
        server = os.environ.get("GITHUB_SERVER_URL", "https://github.com")
        text += f"\n{server}/{repo}/actions/runs/{run}\n"
    text = text[:60000]
    try:
        q = urllib.parse.urlencode({"state": "open", "labels": LABEL, "per_page": 20})
        issues = [i for i in _req("GET", f"/repos/{repo}/issues?{q}")
                  if i.get("title") == ISSUE_TITLE and "pull_request" not in i]
        if issues:
            _req("POST", f"/repos/{repo}/issues/{issues[0]['number']}/comments", {"body": text})
        else:
            # Creating an issue with a label the repo lacks creates the label.
            _req("POST", f"/repos/{repo}/issues",
                 {"title": ISSUE_TITLE, "body": text, "labels": [LABEL]})
        print("notify_issue: posted:", title)
        return True
    except Exception as exc:  # noqa: BLE001
        print(f"notify_issue: failed ({type(exc).__name__}: {exc}):", title)
        return False


def from_discord(payload: dict) -> tuple[str, str]:
    """Turn a Discord webhook payload into (title, markdown body)."""
    parts, title = [], ""
    if payload.get("content"):
        parts.append(str(payload["content"]))
    for e in payload.get("embeds", []):
        title = title or e.get("title", "")
        if e.get("description"):
            parts.append(str(e["description"]))
        for f in e.get("fields", []):
            parts.append(f"**{f.get('name', '')}**\n{f.get('value', '')}")
        if e.get("footer", {}).get("text"):
            parts.append(f"_{e['footer']['text']}_")
    return title or "Notice", "\n\n".join(parts)


def post_discord_payload(payload: dict) -> bool:
    return post(*from_discord(payload))


def main(argv: list[str]) -> int:
    if len(argv) >= 2 and argv[0] == "--discord-json":
        try:
            payload = json.loads(argv[1], strict=False)
        except Exception as exc:  # noqa: BLE001
            payload = {"content": f"(unparsable notice: {exc})\n\n{argv[1]}"}
        post_discord_payload(payload)
    elif len(argv) >= 2 and argv[0] == "--title":
        post(argv[1], sys.stdin.read())
    else:
        print(__doc__)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
