"""Turn scraped rows into a CSV or XLSX download."""

import csv
import io
import json
from fastapi import HTTPException
from fastapi.responses import Response
from openpyxl import Workbook

FORMATS = ("csv", "xlsx")


def flatten(row, prefix=""):
    """{"a": {"b": 1}} -> {"a.b": 1}; lists become JSON text."""
    flat = {}
    for key, value in row.items():
        name = f"{prefix}{key}"
        if isinstance(value, dict):
            flat.update(flatten(value, f"{name}."))
        elif isinstance(value, (list, tuple)):
            flat[name] = json.dumps(value, ensure_ascii=False) if value else ""
        else:
            flat[name] = value
    return flat


def explode(row, key="variants"):
    """One row per variant, so the sheet is a flat list.

    A product carries its variants in a list; kept as one cell that JSON blob
    runs past Excel's 32,767-character limit and the row breaks apart.
    """
    items = row.get(key)
    if not isinstance(items, list) or not items or not all(isinstance(i, dict) for i in items):
        return [row]

    prefix = key[:-1] if key.endswith("s") else key  # variants -> variant.
    base = {k: v for k, v in row.items() if k != key}
    return [{**base, **{f"{prefix}.{k}": v for k, v in item.items()}} for item in items]


def columns(rows):
    """Every column across the rows, in the order they first appear."""
    names = []
    for row in rows:
        for key in row:
            if key not in names:
                names.append(key)
    return names


def to_csv(rows, names):
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=names, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8-sig")  # BOM so Excel reads UTF-8


def to_xlsx(rows, names):
    book = Workbook()
    sheet = book.active
    sheet.append(names)
    for row in rows:
        sheet.append([row.get(n) for n in names])
    buf = io.BytesIO()
    book.save(buf)
    return buf.getvalue()


def export(rows, filename, fmt="csv"):
    """Return the rows as a downloadable CSV or XLSX response."""
    fmt = (fmt or "csv").lower()
    if fmt not in FORMATS:
        raise HTTPException(400, f"format must be one of {', '.join(FORMATS)}")

    rows = [flatten(one) for row in rows for one in explode(row)]
    names = columns(rows)
    if fmt == "csv":
        body = to_csv(rows, names)
        media = "text/csv"
    else:
        body = to_xlsx(rows, names)
        media = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

    return Response(
        content=body,
        media_type=media,
        headers={"Content-Disposition": f'attachment; filename="{filename}.{fmt}"'},
    )
