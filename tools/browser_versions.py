"""Print the Chromium build inside the browser image.

Vulnerability scanners (Trivy, Grype and the like) do not recognise the browser
builds Playwright downloads, so a clean scan says nothing about the browser.
This reads Playwright's own manifest and reports what it installed, so the
version can go on the image as a label, into the release notes and into the
weekly check that flags a newer Playwright.

    python3 tools/browser_versions.py            one line per installed browser
    python3 tools/browser_versions.py --json     the same as a JSON object

Run it with the Python that has playwright installed (the image's /opt/venv).
"""

from __future__ import annotations

import json
import os
import sys
from importlib import metadata
from pathlib import Path


def installed() -> dict[str, str]:
    import playwright

    manifest = Path(playwright.__file__).parent / "driver" / "package" / "browsers.json"
    browsers = json.loads(manifest.read_text())["browsers"]
    root = Path(os.environ.get("PLAYWRIGHT_BROWSERS_PATH", "/ms-playwright"))
    present = {p.name for p in root.iterdir()} if root.is_dir() else set()
    out = {"playwright": metadata.version("playwright")}
    for b in browsers:
        # Directory names are <name with _ for ->-<revision>, e.g.
        # chromium_headless_shell-1200.
        folder = f"{b['name'].replace('-', '_')}-{b['revision']}"
        if folder in present:
            out[b["name"]] = f"{b.get('browserVersion', '?')} (r{b['revision']})"
    return out


def main() -> int:
    found = installed()
    if len(found) < 2:
        print("no Playwright browser is installed", file=sys.stderr)
        return 1
    if "--json" in sys.argv:
        print(json.dumps(found, sort_keys=True))
    else:
        for name, version in found.items():
            print(f"{name} {version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
