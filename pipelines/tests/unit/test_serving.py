"""D10 serving layer (ADR-D08): views over the lake catalog, the publishing gate, the localhost API.

Test lake: real ENTSO-E price fixtures (local-only; skip in CI) written as silver with pointers, then the
real catalog builder. Proves: views union the zones that exist and stay empty (not failing) for assets not
built yet; every row carries `publishable`, false while zone rights are unknown; a public query is refused
(NotPublishable / HTTP 403) instead of returning rows; the API serves the same rows on 127.0.0.1 and refuses
to bind elsewhere; a model view is never publishable even if a zone's rights were true.
"""

import json
import socket
import threading
import time
import urllib.error
import urllib.request

import pytest

from atlas_pipelines.core.catalog import build_catalog
from atlas_pipelines.serving import views as V
from atlas_pipelines.serving.api import create_app, serve

pytest.importorskip("fastapi")


@pytest.fixture
def lake(tmp_path):
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sim"))
    from sim_helpers import PRICE_DAYS, put_silver
    if not PRICE_DAYS:
        pytest.skip("ENTSO-E fixtures are local-only")
    lake = str(tmp_path / "lake")
    for p in PRICE_DAYS:
        if "2026-11-18" in p.name:
            put_silver(lake, p)
    build_catalog(lake)
    return lake


def test_views_union_zones_flag_rows_and_refuse_public(lake):
    s = V.Serving(lake)
    avail = {v["view"]: v["zones"] for v in s.views()}
    assert avail["prices_daily"] == 3 and avail["index_monthly"] == 0
    df = s.query("prices_daily")
    assert set(df["zone"]) == {"DE_LU", "ES", "SE3"} and df["publishable"].to_list() == [False] * 3
    assert s.query("index_monthly").is_empty()
    with pytest.raises(V.NotPublishable):
        s.query("prices_daily", public=True)
    with pytest.raises(KeyError):
        s.query("raw_tables")


def test_model_views_are_never_publishable_even_with_zone_rights(monkeypatch):
    monkeypatch.setattr(V, "_publishing", lambda: ({"DE_LU": {"raw_prices": True, "derived_index": True}}, True))
    assert V.publishable("raw_prices", "DE_LU") and V.publishable("derived_index", "DE_LU")
    assert not V.publishable("model", "DE_LU") and not V.publishable("raw_prices", "ES")


def free_port():
    with socket.socket() as so:
        so.bind(("127.0.0.1", 0))
        return so.getsockname()[1]


def test_api_serves_rows_and_403_for_public_on_localhost(lake):
    import uvicorn
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(create_app(lake, atlas_url="http://127.0.0.1:1"), host="127.0.0.1", port=port,
                                           log_level="error"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    for _ in range(100):
        if server.started:
            break
        time.sleep(0.05)
    try:
        base = f"http://127.0.0.1:{port}"
        metadata = json.loads(urllib.request.urlopen(f"{base}/v1/markets", timeout=10).read())
        us = {m['zone']: m for m in metadata['markets'] if m['native_index']}
        assert set(us) == {'HB_NORTH', 'WESTERN_HUB'}
        assert all(m['currency'] == 'USD' and not m['forecasts'] for m in us.values())
        for query, code in [('zone=HB_NORTH&public=true', 403), ('zone=DE_LU', 404)]:
            with pytest.raises(urllib.error.HTTPError) as e:
                urllib.request.urlopen(f'{base}/v1/us-backtests?{query}', timeout=10)
            assert e.value.code == code
        for query, code in [('zone=HB_NORTH&month=2026-11-01&public=true', 403),
                            ('zone=OTHER&month=2026-11-01', 422),
                            ('zone=HB_NORTH&month=2026-11-02', 422),
                            ('zone=HB_NORTH&month=2026-11-01', 503)]:
            with pytest.raises(urllib.error.HTTPError) as e:
                urllib.request.urlopen(f'{base}/v1/battery-report?{query}', timeout=10)
            assert e.value.code == code
        body = json.loads(urllib.request.urlopen(f"{base}/v1/views/prices_daily?zone=ES", timeout=10).read())
        assert body["version"] == V.SERVING_VERSION and len(body["rows"]) == 1 and body["all_publishable"] is False
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(f"{base}/v1/views/prices_daily?public=true", timeout=10)
        assert e.value.code == 403
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(f"{base}/v1/pipeline_health", timeout=10)
        assert e.value.code == 503                    # control plane unreachable: reported, not hidden
    finally:
        server.should_exit = True
        t.join(timeout=5)


def test_serve_refuses_non_localhost(tmp_path):
    with pytest.raises(SystemExit):
        serve(str(tmp_path), host="0.0.0.0")
