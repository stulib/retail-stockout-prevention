"""Remove workspace hosts, workspace IDs, and employee emails from committed outputs."""
from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

_OCTET = r"(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)"
_IPV4 = rf"{_OCTET}(?:\.{_OCTET}){{3}}"
_PUBLIC_IPV4 = rf"(?!127\.0\.0\.1\b|0\.0\.0\.0\b){_IPV4}"  # loopback/unspecified are not identifying

PATTERNS: list[tuple[re.Pattern, str]] = [
    (re.compile(r"[A-Za-z0-9.-]+\.(?:cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com)"),
     "<workspace-host>"),
    (re.compile(r"[A-Za-z0-9.-]+\.dev\.databricks\.com"), "<internal-host>"),
    # Databricks Apps URLs embed the app name and workspace ID
    (re.compile(r"[A-Za-z0-9.-]+\.databricksapps\.com"), "<app-host>"),
    (re.compile(r"[A-Za-z0-9._%+-]+@databricks\.com"), "<user>"),
    (re.compile(r"\bo=\d{6,}\b"), "o=<workspace-id>"),
    # local home directories (macOS /Users/<name>/, Linux /home/<name>/); '<' excluded so placeholders don't re-match
    (re.compile(r"/(Users|home)/[^/\s\"'<{\\]+/"), r"/\1/<user>/"),
    # cloud storage locations (expose account IDs, bucket names, catalog/table UUIDs); '<' excluded so placeholders don't re-match
    (re.compile(r"(?:s3|abfss|gs)://[^\s\"'|<]+"), "<storage-location>"),
    # object-store hostnames outside URLs, e.g. in urllib3 pool warnings (bucket names embed account IDs)
    (re.compile(r"[A-Za-z0-9.-]+\.(?:s3[A-Za-z0-9.-]*\.amazonaws\.com|(?:blob|dfs)\.core\.windows\.net)"
                r"|(?:[A-Za-z0-9.-]+\.)?storage\.googleapis\.com"), "<storage-host>"),
    # browser User-Agent strings in app access logs (before the IPv4 rule: they embed dotted versions)
    (re.compile(r'Mozilla/5\.0 \([^"\n]*'), "<user-agent>"),
    # numeric <user-id>@<workspace-id> pairs in app access logs
    (re.compile(r"\b\d{10,}@\d{10,}\b"), "<user-id>@<workspace-id>"),
    # client IPv4 addresses, only in log-like positions so version strings (1.40.0, 4.6.0.1) are untouched:
    # the access-log client field ("[HTTP] <ip> - ...", "<ip> - -") or the value of an ip/client/addr key
    (re.compile(rf'(\] |\b(?:ip|client(?:_ip)?|addr|remote_addr|forwarded-for)[=:]?\s*"?){_PUBLIC_IPV4}(?![.\d])',
                re.I), r"\1<ip>"),
    (re.compile(rf"(?<![\w./=-]){_PUBLIC_IPV4}(?= - )"), "<ip>"),
    # principal UUIDs in SHOW GRANTS table cells, e.g. "|<uuid>|READ METADATA|"
    (re.compile(r"(?<=\|)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}(?=\s*\|)"), "<principal-id>"),
]
DEFAULT_PATHS = ["notebooks", "evidence", "deck", "README.md"]
SUFFIXES = {".ipynb", ".md", ".json", ".log", ".txt", ".py", ".yml", ".yaml"}


def _patterns() -> list[tuple[re.Pattern, str]]:
    catalog = os.environ.get("CATALOG")
    if catalog and catalog != "freshmart":
        return PATTERNS + [(re.compile(rf"\b{re.escape(catalog)}\b"), "<catalog>")]
    return PATTERNS


def scrub_text(text: str) -> str:
    for pattern, repl in _patterns():
        text = pattern.sub(repl, text)
    return text


def find_leaks(text: str) -> list[str]:
    return [m.group(0) for pattern, _ in _patterns() for m in pattern.finditer(text)]


def iter_files(paths: list[str]):
    for p in map(Path, paths):
        if p.is_file():
            yield p
        elif p.is_dir():
            yield from (f for f in p.rglob("*") if f.is_file() and f.suffix in SUFFIXES)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--fix", action="store_true")
    ap.add_argument("paths", nargs="*", default=DEFAULT_PATHS)
    args = ap.parse_args(argv)
    leaks = 0
    for f in iter_files(args.paths):
        text = f.read_text(errors="ignore")
        found = find_leaks(text)
        if not found:
            continue
        if args.fix:
            f.write_text(scrub_text(text))
            print(f"scrubbed {len(found)} in {f}")
        else:
            leaks += len(found)
            print(f"LEAK {f}: {sorted(set(found))[:5]}")
    return 1 if (args.check and leaks) else 0


if __name__ == "__main__":
    sys.exit(main())
