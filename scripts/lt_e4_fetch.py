"""E4 scenario inputs (TYNDP 2026 demand, hydro, grid, economic variants; Eurostat HICP): OWNER-RUN fetch.

Why: the Germany scenarios (PHASE_E_PLAN.md 3.3, ADR-E05) need inputs that the approved E0 batch did
not include. The exact files, hosts and byte caps are fixed in config/lt/e4-fetch-request.yaml so
the owner approves a concrete list, and every attempt leaves a receipt.

  head   network, sizes only: HEAD each file (no body), print status and Content-Length, total
         against the caps, and write nothing.
  fetch  network: download every file into a NEW local_only/lt/raw/e4-<utc stamp>/ with
         <name>.meta.json (URL, final URL, status, outcome class, bytes, SHA-256, times).

Invariants: only allowed hosts (also after redirects); a file over max_file_bytes or a batch over
max_total_bytes is refused or cut off and recorded as failed, never kept; nothing is overwritten
(the folder is new); every attempt gets an outcome class (succeeded / failed_definite / unknown).
Downloads use the system curl with certificate checks on (Python could not verify some chains,
2026-12-05). Run with the pipelines venv from the repo root. Data stays local (gitignored).
"""
import argparse
import hashlib
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import yaml

REPO = Path(__file__).resolve().parents[1]
REQUEST = REPO / "config/lt/e4-fetch-request.yaml"
RAW_ROOT = REPO / "local_only/lt/raw"
CODE_VERSION = "lt-e4-fetch-1"


def load_request(path: Path = REQUEST) -> dict:
    req = yaml.safe_load(path.read_text(encoding="utf-8"))
    if req.get("version") != 1:
        raise ValueError(f"{path}: version 1 required")
    names = [f["name"] for f in req["files"]]
    if len(names) != len(set(names)) or any("/" in n or "\\" in n or n.startswith(".") for n in names):
        raise ValueError(f"{path}: file names must be unique plain names")
    for f in req["files"]:
        if not host_allowed(f["url"], req["allowed_hosts"]):
            raise ValueError(f"{f['name']}: host of {f['url']} is not in allowed_hosts")
    return req


def host_allowed(url: str, hosts: list[str]) -> bool:
    u = urlparse(url)
    return u.scheme == "https" and u.hostname in hosts


def budget(sizes: dict[str, int | None], req: dict) -> list[str]:
    """Problems with a planned batch (empty = within the caps). Unknown sizes count as max_file_bytes."""
    problems = [f"{n}: {s} bytes > max_file_bytes" for n, s in sizes.items() if s is not None and s > req["max_file_bytes"]]
    total = sum(req["max_file_bytes"] if s is None else s for s in sizes.values())
    if total > req["max_total_bytes"] and all(s is not None for s in sizes.values()):
        problems.append(f"total {total} bytes > max_total_bytes")
    return problems


def parse_head(stdout: str) -> tuple[int | None, int | None, str]:
    """curl -I -L output plus a last line "<status> <final url>": status, last Content-Length, final URL."""
    lines = stdout.rstrip().splitlines()
    parts = lines[-1].split(" ", 1) if lines else []
    status = int(parts[0]) if parts and parts[0].isdigit() and int(parts[0]) > 0 else None
    length = None
    for line in lines[:-1]:                            # the last response's Content-Length (after redirects)
        if line.lower().startswith("content-length:"):
            length = int(line.split(":", 1)[1].strip())
    return status, length, parts[1] if len(parts) > 1 else ""


def curl_head(url: str) -> tuple[int | None, int | None, str]:
    r = subprocess.run(["curl", "-sS", "-I", "-L", "--proto", "=https", "--max-time", "60",
                        "-w", "\n%{http_code} %{url_effective}", url], capture_output=True, text=True)
    return parse_head(r.stdout)


def curl_get(url: str, target: Path, max_bytes: int) -> dict:
    """Download to target under a byte cap. Returns the receipt fields (never raises on network errors)."""
    tmp = target.with_name(target.name + ".part")
    r = subprocess.run(["curl", "-sS", "-L", "--proto", "=https", "--max-time", "3600", "--max-filesize", str(max_bytes),
                        "-o", str(tmp), "-w", "%{http_code} %{url_effective}", url], capture_output=True, text=True)
    parts = r.stdout.split(" ", 1)
    status = int(parts[0]) if parts and parts[0].isdigit() and int(parts[0]) > 0 else None
    return {"curl_exit": r.returncode, "status": status, "final_url": parts[1] if len(parts) > 1 else "",
            "stderr": r.stderr.strip()[:500], "tmp": tmp}


def settle(res: dict, target: Path, req: dict, used: int) -> dict:
    """Outcome class and bytes for one download; keeps the file only when it fully qualifies."""
    tmp: Path = res.pop("tmp")
    size = tmp.stat().st_size if tmp.exists() else 0
    out = {**res, "bytes": size, "sha256": None}
    if res["curl_exit"] == 63 or size > req["max_file_bytes"] or used + size > req["max_total_bytes"]:
        out.update(outcome="failed_definite", error_class="over_cap")
    elif res["final_url"] and not host_allowed(res["final_url"], req["allowed_hosts"]):
        out.update(outcome="failed_definite", error_class="redirect_host")
    elif res["curl_exit"] != 0 or res["status"] is None:
        out.update(outcome="unknown", error_class="network")
    elif res["status"] != 200:
        out.update(outcome="failed_definite", error_class=f"http_{res['status']}")
    else:
        out.update(outcome="succeeded", error_class=None,
                   sha256="sha256:" + hashlib.sha256(tmp.read_bytes()).hexdigest())
        tmp.replace(target)
        return out
    tmp.unlink(missing_ok=True)                        # nothing partial or over-cap is kept
    return out


def verified(out_dir: Path, name: str) -> tuple[Path, dict]:
    """A fetched file and its receipt, only if the receipt says succeeded and the bytes still match.

    Readers (scripts/lt_e4_inputs.py) call this before opening anything, so an edited, truncated or
    failed download is refused instead of silently extracted. Raises ValueError("integrity ...").
    """
    path, meta_path = out_dir / name, out_dir / f"{name}.meta.json"
    if not path.exists() or not meta_path.exists():
        raise ValueError(f"integrity: {name} or its receipt is missing in {out_dir}")
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    if meta.get("outcome") != "succeeded" or meta.get("name") != name:
        raise ValueError(f"integrity: receipt for {name} is not a succeeded fetch of that file")
    h = hashlib.sha256()
    with path.open("rb") as f:                         # streamed: Demand.zip is ~440 MB
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    digest = "sha256:" + h.hexdigest()
    if digest != meta.get("sha256") or path.stat().st_size != meta.get("bytes"):
        raise ValueError(f"integrity: {name} does not match its receipt (bytes or SHA-256)")
    return path, {"name": name, "url": meta["url"], "sha256": digest, "bytes": meta["bytes"],
                  "fetched_utc": meta["finished_utc"]}


def latest_batch(require: str, root: Path = RAW_ROOT) -> Path:
    """Newest e4-<stamp> folder that holds `require` (stamps sort as time).

    Several requests write separate folders (e.g. the main batch and the README follow-up), so the
    caller names the file it needs; a later fetch of other files never hides an earlier one.
    """
    dirs = sorted(p for p in root.glob("e4-*") if p.is_dir() and (p / f"{require}.meta.json").exists())
    if not dirs:
        raise ValueError(f"no e4-<stamp> fetch folder with {require} under {root}")
    return dirs[-1]


def cmd_head(req: dict) -> int:
    sizes = {}
    for f in req["files"]:
        status, length, final = curl_head(f["url"])
        sizes[f["name"]] = length
        ok = "" if host_allowed(final or f["url"], req["allowed_hosts"]) else "  REDIRECT TO A NON-ALLOWED HOST"
        print(f"{f['name']:32} status {status}  bytes {length if length is not None else 'unknown':>12}{ok}")
    known = sum(s for s in sizes.values() if s is not None)
    print(f"known total {known} bytes ({known / 2**30:.2f} GiB); caps: file {req['max_file_bytes']}, "
          f"batch {req['max_total_bytes']}")
    for p in budget(sizes, req):
        print("OVER CAP:", p)
    return 0


def cmd_fetch(req: dict) -> int:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = RAW_ROOT / f"e4-{stamp}"
    out_dir.mkdir(parents=True, exist_ok=False)
    used, failed = 0, 0
    for f in req["files"]:
        started = datetime.now(timezone.utc).isoformat()
        res = settle(curl_get(f["url"], out_dir / f["name"], req["max_file_bytes"]), out_dir / f["name"], req, used)
        if res["outcome"] == "succeeded":
            used += res["bytes"]
        else:
            failed += 1
        rec = {"code_version": CODE_VERSION, "name": f["name"], "url": f["url"], "why": f["why"],
               "started_utc": started, "finished_utc": datetime.now(timezone.utc).isoformat(), **res}
        (out_dir / f"{f['name']}.meta.json").write_text(json.dumps(rec, indent=2) + "\n", encoding="utf-8")
        print(f"{f['name']:32} {res['outcome']:15} {res['bytes']:>12} bytes {res.get('error_class') or ''}")
    print(f"{len(req['files']) - failed}/{len(req['files'])} succeeded -> {out_dir}")
    return 0 if failed == 0 else 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("cmd", choices=("head", "fetch"))
    ap.add_argument("--request", type=Path, default=REQUEST)
    args = ap.parse_args(argv)
    req = load_request(args.request)
    return cmd_head(req) if args.cmd == "head" else cmd_fetch(req)


if __name__ == "__main__":
    sys.exit(main())
