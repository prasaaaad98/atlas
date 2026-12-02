"""Read-only serving API on localhost (D10; ADR-D08). The only data contract for any UI.

Why it exists: the dashboard (and a later product UI) calls these endpoints instead of reading the lake,
so the publishing gate and view versions live in one place.
  GET /v1/views                          the views, their rights class, zones available, version
  GET /v1/markets                        supported zones, native units, interval rules and capabilities
  GET /v1/battery-report?zone=&month=     hash-checked current US monthly Markdown, internal only
  GET /v1/views/{view}?zone=&from=&to=&limit=&public=   rows (each with `publishable`); public=true -> 403
                                                        if any row is not publishable
  GET /v1/pipeline_health                Atlas assets with partition counts by status (ATLAS_URL)
  POST /v1/refresh                       rebuild the views after the catalog changed
Binds to 127.0.0.1 only (serve refuses any other host). Who calls it: `python -m atlas_pipelines serve`,
dashboard/app.py, tests.
"""

from __future__ import annotations

import json
import os
import urllib.request
import urllib.error

from fastapi import FastAPI, HTTPException, Query

from atlas_pipelines.serving.views import SERVING_VERSION, NotPublishable, Serving, market_metadata

LOCALHOST = "127.0.0.1"


def create_app(lake_root: str, atlas_url: str | None = None) -> FastAPI:
    serving = Serving(lake_root)
    atlas = atlas_url or os.environ.get("ATLAS_URL", "http://127.0.0.1:8080")
    app = FastAPI(title="Atlas serving (internal)", version=SERVING_VERSION)

    @app.get("/v1/markets")
    def markets():
        return {"version": SERVING_VERSION, "markets": market_metadata()}

    @app.get("/v1/battery-report")
    def battery_report(zone: str, month: str, public: bool = False):
        from atlas_pipelines.serving.reports import read_report
        if public:
            raise HTTPException(403, 'battery reports are internal research')

        def resolve(asset, partition):
            try:
                with urllib.request.urlopen(f'{atlas}/assets/{asset}/partitions/{partition}', timeout=10) as r:
                    return json.loads(r.read()).get('current')
            except urllib.error.HTTPError as error:
                if error.code == 404:
                    return None
                raise
        try:
            return read_report(lake_root, zone, month, resolve)
        except FileNotFoundError as error:
            raise HTTPException(404, str(error)) from None
        except ValueError as error:
            raise HTTPException(422, str(error)) from None
        except OSError as error:
            raise HTTPException(503, f'report unavailable: {error}') from None

    @app.get("/v1/views")
    def views():
        return {"version": SERVING_VERSION, "internal_notice": "Internal: not for distribution", "views": serving.views()}

    @app.get("/v1/views/{view}")
    def rows(view: str, zone: str | None = None, date_from: str | None = Query(None, alias="from"),
             date_to: str | None = Query(None, alias="to"), limit: int = Query(100_000, le=1_000_000), public: bool = False):
        try:
            df = serving.query(view, zone, date_from, date_to, limit, public)
        except KeyError as e:
            raise HTTPException(404, str(e)) from None
        except NotPublishable as e:
            raise HTTPException(403, str(e)) from None
        return {"version": SERVING_VERSION, "view": view, "rows": json.loads(df.write_json()) if df.height else [],
                "all_publishable": bool(df.height and df["publishable"].all())}

    @app.get("/v1/pipeline_health")
    def pipeline_health():
        try:
            with urllib.request.urlopen(f"{atlas}/assets", timeout=10) as r:   # noqa: S310 (localhost control plane)
                return {"version": SERVING_VERSION, "assets": json.loads(r.read())}
        except OSError as e:
            raise HTTPException(503, f"control plane not reachable: {e}") from None

    @app.get("/v1/scorecards")
    def scorecards():
        """Backtest scorecards (research runs under reports/forecast/backtests; never publishable). They move to
        gold.model_scorecard once the model line-up is stable (D2 note)."""
        from pathlib import Path

        import polars as pl

        from atlas_pipelines.core import config
        out = []
        for f in sorted((config.REPO_ROOT / "reports" / "forecast" / "backtests").glob("*/scorecard.parquet")):
            df = pl.read_parquet(f).with_columns(pl.lit(f.parent.name).alias("backtest"), pl.lit(False).alias("publishable"))
            out += json.loads(df.write_json())
        return {"version": SERVING_VERSION, "source": "reports/forecast/backtests (internal research)", "rows": out,
                "path_note": str(Path("reports") / "forecast" / "backtests")}

    @app.get('/v1/us-backtests')
    def us_backtests(zone: str, public: bool = False):
        from atlas_pipelines.core import config
        from atlas_pipelines.serving.us_reports import reports
        if public: raise HTTPException(403,'US backtests are internal research')
        if not any(m['zone']==zone and m['native_index'] for m in market_metadata()):
            raise HTTPException(404,'unknown US hub')
        try:
            return {'runs':reports(config.REPO_ROOT/'reports/forecast/us_backtests',zone)}
        except (ValueError,OSError) as error:
            raise HTTPException(503,f'US research report unavailable: {error}') from None

    @app.post("/v1/refresh")
    def refresh():
        serving.refresh()
        return {"version": SERVING_VERSION, "views": serving.views()}

    return app


def serve(lake_root: str, host: str = LOCALHOST, port: int = 8090) -> None:
    if host != LOCALHOST:
        raise SystemExit("the serving API binds to 127.0.0.1 only (internal; ADR-D08)")
    import uvicorn
    uvicorn.run(create_app(lake_root), host=host, port=port, log_level="warning")
