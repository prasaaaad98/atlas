"""Read saved EEX auctions and compute an ex-post monthly carbon-cost proxy.

Called by the isolated E0 CLI. No network, storage writes or Atlas server imports.
Missing observations stay missing; successful EUA auctions are distinct from aviation.
"""
from collections import defaultdict
from contextlib import closing
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from io import BytesIO
from zipfile import ZipFile


def read_archive(path, years):
    # Only the isolated workbook reader needs openpyxl; the Atlas venv stays unchanged.
    import openpyxl

    rows = []
    with ZipFile(path) as archive:
        for year in years:
            matches = [n for n in archive.namelist() if n.endswith(f"-{year}-data.xlsx")]
            if len(matches) != 1:
                raise ValueError(f"missing or ambiguous workbook for {year}")
            member = matches[0]
            if archive.getinfo(member).file_size > 5 * 1024 * 1024:
                raise ValueError("unexpected workbook size")
            with closing(openpyxl.load_workbook(
                    BytesIO(archive.read(member)), read_only=True, data_only=True)) as book:
                sheet = book["Primary Market Auction"]
                headers = {"B6": "Date", "D6": "Auction Name", "E6": "Contract",
                           "F6": "Status", "G6": "Auction Price €/tCO2",
                           "L6": "Auction Volume tCO2"}
                if any(sheet[cell].value != label for cell, label in headers.items()):
                    raise ValueError(f"source layout or units changed: {member}")
                for index, row in enumerate(sheet.iter_rows(min_row=7, values_only=True), 7):
                    if all(v is None for v in row):
                        continue
                    if not isinstance(row[1], datetime) or row[1].year != year:
                        raise ValueError(f"invalid date at {member}:{index}")
                    rows.append({"auction_date": row[1].date().isoformat(),
                                 "auction_name": row[3], "contract": row[4], "status": row[5],
                                 "price_eur_per_tonne": row[6], "volume_tonnes": row[11],
                                 "source_member": member, "source_row": index})
    return rows


def numeric(value, field, positive=False):
    try:
        result = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(f"invalid {field}") from exc
    if not result.is_finite() or result < 0 or (positive and result == 0):
        raise ValueError(f"invalid {field}")
    return result


def monthly_proxy(rows, years, policy):
    if policy["version"] != 1 or not years or len(set(years)) != len(years):
        raise ValueError("invalid proxy configuration")
    months = defaultdict(list)
    seen = set()
    excluded_contracts = excluded_statuses = 0
    for row in rows:
        day = date.fromisoformat(row["auction_date"])
        if day.year not in years or not row["auction_name"]:
            raise ValueError("unexpected auction date or name")
        key = (day, row["auction_name"], row["contract"])
        if key in seen:
            raise ValueError(f"duplicate auction: {key}")
        seen.add(key)
        if row["contract"] in policy["excluded_contracts"]:
            excluded_contracts += 1
            continue
        if row["contract"] != policy["contract"]:
            raise ValueError(f"unknown contract: {row['contract']}")
        if row["status"] in policy["excluded_statuses"]:
            excluded_statuses += 1
            continue
        if row["status"] != policy["success_status"]:
            raise ValueError(f"unknown status: {row['status']}")
        price = numeric(row["price_eur_per_tonne"], "price")
        volume = numeric(row["volume_tonnes"], "volume", positive=True)
        months[day.strftime("%Y-%m")].append((day, price, volume))
    expected = {f"{y}-{m:02d}" for y in years for m in range(1, 13)}
    missing = sorted(expected - months.keys())
    if missing:
        raise ValueError(f"missing months: {', '.join(missing)}")
    output = []
    for month, auctions in sorted(months.items()):
        volume = sum(v for _, _, v in auctions)
        price = sum(p * v for _, p, v in auctions) / volume
        output.append({"month": month, "price_eur_per_tonne": float(price),
                       "auction_volume_tonnes": float(volume), "auction_count": len(auctions),
                       "first_auction_date": min(d for d, _, _ in auctions).isoformat(),
                       "last_auction_date": max(d for d, _, _ in auctions).isoformat()})
    return {"kind": "ex_post_monthly_eua_auction_proxy", "point_in_time": False,
            "unit": policy["unit"], "price_basis": policy["price_basis"],
            "usage": policy["usage"], "contract": policy["contract"],
            "excluded_contract_rows": excluded_contracts,
            "excluded_status_rows": excluded_statuses, "months": output}
