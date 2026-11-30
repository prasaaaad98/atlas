"""Catalog selection must avoid unrelated partition reads during staged backfills."""
from atlas_pipelines.cli import atlas_pointers


def test_only_selected_assets_are_queried():
    class Client:
        def call(self, method, path):
            if path == '/assets':
                return 200, [{'key': 'silver.selected'}, {'key': 'silver.unrelated'}]
            assert path == '/assets/silver.selected/partitions?limit=20000'
            return 200, [{'partition_key': '2022-01-01', 'current': {
                'uri': 'selected.parquet', 'content_hash': 'sha256:catalog-test'}}]
    pointers = atlas_pointers(Client(), ('silver.selected',))
    assert len(pointers) == 1 and pointers[0]['asset_key'] == 'silver.selected'
