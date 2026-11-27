"""Catalog from explicit pointers (B7: `catalog --from-atlas`): only the files named
by current pointers appear, whichever runner owns the pointers."""

import duckdb
import polars as pl

from atlas_pipelines.core.catalog import build_catalog


def test_catalog_uses_only_the_given_pointers(lake):
    import pathlib
    root = pathlib.Path(lake)
    for name, value in (("current", 1.0), ("stale", 99.0)):
        f = root / "gold" / "t__a" / f"date=2026-11-24/attempt={name}/part-0.parquet"
        f.parent.mkdir(parents=True)
        pl.DataFrame({"v": [value]}).write_parquet(f)
    pointers = [{"asset_key": "gold.t__a", "partition_key": "2026-11-24",
                 "uri": "gold/t__a/date=2026-11-24/attempt=current/part-0.parquet"}]
    path, counts = build_catalog(lake, pointers)
    assert counts == {"gold.t__a": 1}
    con = duckdb.connect(str(path), read_only=True)
    try:
        assert con.execute('SELECT v FROM "gold"."t"').fetchall() == [(1.0,)]  # the stale attempt is invisible
    finally:
        con.close()


def test_pointer_to_a_file_not_in_this_lake_names_it_and_keeps_the_old_catalog(lake):
    """Failure case (2026-11-27): demo-b7 wrote pointers for its own lake into the shared database."""
    import pathlib

    import pytest

    from atlas_pipelines.core.catalog import MissingFilesError
    root = pathlib.Path(lake)
    f = root / "gold" / "t__a" / "date=2026-11-24/attempt=here/part-0.parquet"
    f.parent.mkdir(parents=True)
    pl.DataFrame({"v": [1.0]}).write_parquet(f)
    good = {"asset_key": "gold.t__a", "partition_key": "2026-11-24", "uri": "gold/t__a/date=2026-11-24/attempt=here/part-0.parquet"}
    path, _ = build_catalog(lake, [good])
    before = path.read_bytes()
    gone = {"asset_key": "gold.t__a", "partition_key": "2025-03-30", "uri": "gold/t__a/date=2025-03-30/attempt=elsewhere/part-0.parquet"}
    with pytest.raises(MissingFilesError) as e:
        build_catalog(lake, [good, gone])
    assert len(e.value.paths) == 1 and e.value.paths[0].endswith("attempt=elsewhere/part-0.parquet")
    assert path.read_bytes() == before
