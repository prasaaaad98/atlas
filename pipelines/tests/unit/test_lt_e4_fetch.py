"""E4 input fetch (scripts/lt_e4_fetch.py): request validation, caps and outcome classes, no network.

The "download" in settle() tests is a copy of a real owner-fetched TYNDP file (Nodes.zip, E0 batch;
skipped when absent). Failure tests: non-allowed host, duplicate/unsafe names, over the file cap,
over the batch cap, redirect to another host, HTTP error, curl network error (outcome unknown).
"""
import importlib.util
import shutil

import pytest
import yaml

from conftest import REPO

spec = importlib.util.spec_from_file_location("lt_e4_fetch", REPO / "scripts/lt_e4_fetch.py")
F = importlib.util.module_from_spec(spec)
spec.loader.exec_module(F)

NODES = REPO / "local_only/lt/raw/20261128T220611Z-7cc05fd9/Nodes.zip"


def test_the_committed_request_is_valid_and_only_names_allowed_hosts():
    req = F.load_request()
    assert {f["name"] for f in req["files"]} >= {"Demand.zip", "hicp_monthly_index.json"}
    assert all(F.host_allowed(f["url"], req["allowed_hosts"]) for f in req["files"])


def test_bad_requests_are_refused(tmp_path):
    base = yaml.safe_load(F.REQUEST.read_text(encoding="utf-8"))
    for bad in ({"url": "https://example.com/x.zip"}, {"url": "http://ec.europa.eu/x"}, {"name": "../x.zip"}):
        req = {**base, "files": [{**base["files"][0], **bad}]}
        p = tmp_path / "r.yaml"
        p.write_text(yaml.safe_dump(req), encoding="utf-8")
        with pytest.raises(ValueError):
            F.load_request(p)
    p.write_text(yaml.safe_dump({**base, "files": [base["files"][0], base["files"][0]]}), encoding="utf-8")
    with pytest.raises(ValueError, match="unique"):
        F.load_request(p)


def test_budget_counts_unknown_sizes_at_the_file_cap():
    req = {"max_file_bytes": 100, "max_total_bytes": 250}
    assert F.budget({"a": 100, "b": 100}, req) == []
    assert F.budget({"a": 101}, req) == ["a: 101 bytes > max_file_bytes"]
    assert F.budget({"a": 100, "b": 100, "c": 60}, req) == ["total 260 bytes > max_total_bytes"]
    assert F.budget({"a": None, "b": 100}, req) == []            # unknown: fetched under the per-file cap


def test_parse_head_takes_the_last_responses_length_after_a_redirect():
    out = ("HTTP/1.1 302 Found\r\nContent-Length: 0\r\nLocation: https://x/y\r\n\r\n"
           "HTTP/1.1 200 OK\r\nContent-Length: 23057\r\n\r\n\n200 https://2026-data.entsos-tyndp-scenarios.eu/Nodes.zip")
    assert F.parse_head(out) == (200, 23057, "https://2026-data.entsos-tyndp-scenarios.eu/Nodes.zip")
    assert F.parse_head("") == (None, None, "")


@pytest.fixture
def req():
    return {"allowed_hosts": ["2026-data.entsos-tyndp-scenarios.eu"], "max_file_bytes": 10**6, "max_total_bytes": 10**6}


def _download(tmp_path, **kw):
    if not NODES.exists():
        pytest.skip("real TYNDP Nodes.zip is local-only")
    target = tmp_path / "Nodes.zip"
    tmp = target.with_name(target.name + ".part")
    shutil.copyfile(NODES, tmp)
    res = {"curl_exit": 0, "status": 200, "final_url": "https://2026-data.entsos-tyndp-scenarios.eu/Nodes.zip",
           "stderr": "", "tmp": tmp, **kw}
    return res, target, tmp


def test_settle_keeps_a_good_download_with_its_hash(tmp_path, req):
    res, target, tmp = _download(tmp_path)
    out = F.settle(res, target, req, used=0)
    assert out["outcome"] == "succeeded" and out["bytes"] == 23057 and target.exists() and not tmp.exists()
    assert out["sha256"] == "sha256:7559f40fe67c69597cacd05267fc1c9c74f3f351d912ef08e141081723ab61cc"


@pytest.mark.parametrize("kw,used,outcome,cls", [
    ({}, 10**6 - 100, "failed_definite", "over_cap"),                          # batch cap
    ({"curl_exit": 63}, 0, "failed_definite", "over_cap"),                     # curl --max-filesize hit
    ({"final_url": "https://evil.example/Nodes.zip"}, 0, "failed_definite", "redirect_host"),
    ({"status": 404}, 0, "failed_definite", "http_404"),
    ({"curl_exit": 28, "status": None}, 0, "unknown", "network"),              # timeout: unknown outcome
])
def test_settle_never_keeps_a_refused_or_partial_file(tmp_path, req, kw, used, outcome, cls):
    res, target, tmp = _download(tmp_path, **kw)
    out = F.settle(res, target, req, used=used)
    assert (out["outcome"], out["error_class"]) == (outcome, cls)
    assert not target.exists() and not tmp.exists() and out["sha256"] is None
