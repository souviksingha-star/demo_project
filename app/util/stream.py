"""Streaming responses, so a long crawl does not sit silent until it finishes.

A proxy in front of the app will drop a request that sends nothing for a while,
which is what a `limit=200` crawl looks like.  These helpers send each row as it
is scraped, so bytes keep flowing.
"""

import csv
import io
import json

from fastapi import HTTPException
from fastapi.responses import StreamingResponse

from app.util.csv import FORMATS, explode, flatten, to_xlsx

XLSX_MEDIA = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def json_stream(head, key, rows):
    """Stream {**head, key: [...rows], "count": n} while the crawl runs.

    The body is ordinary JSON - a client can still parse it whole at the end -
    but "count" lands last, because it is not known until the crawl closes.
    """

    async def body():
        yield (json.dumps(head, ensure_ascii=False)[:-1] + f', "{key}": [').encode()
        count = 0
        async for row in rows:
            chunk = json.dumps(row, ensure_ascii=False)
            yield ((b"," if count else b"") + chunk.encode())
            count += 1
        yield f'], "count": {count}}}'.encode()

    return StreamingResponse(body(), media_type="application/json")


async def csv_body(rows):
    """CSV a row at a time.  Columns come from the first row - see export_stream."""
    buf = io.StringIO()
    writer = None
    yield b"\xef\xbb\xbf"  # BOM, or Excel mangles UTF-8 on Windows
    async for row in rows:
        for one in explode(row):
            flat = flatten(one)
            if writer is None:
                writer = csv.DictWriter(buf, fieldnames=list(flat), extrasaction="ignore")
                writer.writeheader()
            writer.writerow(flat)
        chunk = buf.getvalue()
        buf.seek(0)
        buf.truncate(0)
        yield chunk.encode("utf-8")


def export_stream(rows, filename, fmt="csv"):
    """Download the rows as CSV (streamed) or XLSX (built, then sent).

    CSV goes out row by row, so its columns are fixed by the first row; a later
    row with extra keys keeps only the columns already in the header.  XLSX is a
    zip written as a whole, so it cannot stream - use CSV for the big crawls.
    """
    fmt = (fmt or "csv").lower()
    if fmt not in FORMATS:
        raise HTTPException(400, f"format must be one of {', '.join(FORMATS)}")

    disposition = {"Content-Disposition": f'attachment; filename="{filename}.{fmt}"'}
    if fmt == "csv":
        return StreamingResponse(csv_body(rows), media_type="text/csv", headers=disposition)

    async def xlsx_body():
        collected = [flatten(one) async for row in rows for one in explode(row)]
        names = []
        for row in collected:
            names += [k for k in row if k not in names]
        yield to_xlsx(collected, names)

    return StreamingResponse(xlsx_body(), media_type=XLSX_MEDIA, headers=disposition)
