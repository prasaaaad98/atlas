"""Publishing gate (PHASE_C_PLAN.md §6.4; C5, used by C6 and C8).

Why it exists: index values derived from data whose re-use terms aren't confirmed must never leave
as public output by accident. Every public export calls `require_public`; it refuses any zone whose
registry `publishing.derived_index` is not true. Internal outputs never call it.
Who calls it: report/export code (C6 studies, C8 reports), tests.
"""

from __future__ import annotations

from atlas_pipelines.core.markets import Market

STATES = ("unknown", "false", "true")


class PublishingError(RuntimeError):
    pass


def _state(v) -> str:
    return {True: "true", False: "false"}.get(v, str(v))


def statuses(market: Market) -> dict[str, dict]:
    sec = ((market.raw or {}).get(market.id) or {}).get("publishing") or {}
    out = {}
    for zone in market.zones:
        z = sec.get(zone)
        if not isinstance(z, dict) or _state(z.get("derived_index")) not in STATES or not isinstance(z.get("raw_prices"), bool) \
                or not z.get("attribution"):
            raise ValueError(f"{market.source_file}: {market.id}.publishing.{zone} needs raw_prices (bool), "
                             f"derived_index in {STATES} and attribution")
        out[zone] = {"raw_prices": z["raw_prices"], "derived_index": _state(z["derived_index"]), "attribution": z["attribution"]}
    return out


def allowed(market: Market, zone: str) -> bool:
    return statuses(market)[zone]["derived_index"] == "true"


def require_public(market: Market, zones: list[str]) -> None:
    st = statuses(market)
    refused = {z: st[z]["derived_index"] for z in zones if st[z]["derived_index"] != "true"}
    if refused:
        raise PublishingError(f"public output refused for {refused} (derived_index must be true; "
                              f"see {market.source_file}: {market.id}.publishing)")
