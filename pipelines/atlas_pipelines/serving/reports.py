"""Internal battery reports resolved through current Atlas pointers.

Used by the serving API. Validate registry identity and file hashes before
returning Markdown; arbitrary lake paths and public exports are not accepted.
"""
from datetime import date
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path
from atlas_pipelines.serving.views import market_metadata


def read_report(lake_root, zone, month, resolve):
    metadata = next((m for m in market_metadata() if m['zone'] == zone and m['native_index']), None)
    if metadata is None:
        raise ValueError('no native battery report for this zone')
    day = date.fromisoformat(month)
    if day.day != 1 or str(day) != month:
        raise ValueError('month must be YYYY-MM-01')
    asset = 'gold.report_battery__' + metadata['id'] + '_' + zone.lower()
    pointer = resolve(asset, month)
    if not pointer:
        raise FileNotFoundError('no current report for this month')
    path = absolute_path(lake_root, pointer['uri'])
    if sha256_file(path) != pointer['content_hash']:
        raise ValueError('report hash differs from current pointer')
    return dict(zone=zone, month=month, currency=metadata['currency'], publishable=False,
                content_hash=pointer['content_hash'], markdown=path.read_text(encoding='utf-8'))
