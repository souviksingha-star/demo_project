"""Control Z (controlz.world) - a Shopify store, read through the shared spiders."""

from fastapi import APIRouter

from app.scrapy_core.cashify import run, stream
from app.util.csv import export
from app.util.stream import export_stream, json_stream
from app.scrapy_core.shopify import CollectionSpider, ProductListSpider, ProductSpider

router = APIRouter(prefix="/controlz", tags=["controlz"])

BASE = "https://controlz.world"


@router.get("")
async def scrape(url: str = BASE, collection: str = "", limit: int = 20):
    """No collection yet -> the collection list.  One given -> its products."""
    if not collection:
        head = {"step": "collections", "url": url}
        return json_stream(head, "collections", stream(CollectionSpider, base=url))

    head = {"step": "products", "url": url, "collection": collection}
    rows = stream(ProductListSpider, base=url, collection=collection, limit=limit)
    return json_stream(head, "products", rows)


@router.get("/collections")
async def get_collections(url: str = BASE):
    """Just the collection list."""
    return json_stream({"url": url}, "collections", stream(CollectionSpider, base=url))


@router.get("/collections/{collection}")
async def get_products(collection: str, url: str = BASE, limit: int = 20):
    """Products of one collection."""
    rows = stream(ProductListSpider, base=url, collection=collection, limit=limit)
    return json_stream({"collection": collection}, "products", rows)


@router.get("/product")
async def get_product(url: str = "", handle: str = ""):
    """One product, by page URL (?variant=... is honoured) or by handle."""
    items = await run(ProductSpider, base=BASE, url=url, handle=handle)
    return items[0] if items else {}


@router.get("/export")
async def export_rows(url: str = BASE, collection: str = "", limit: int = 20, format: str = "csv"):
    """The same rows as GET /controlz, as a CSV or XLSX download."""
    if not collection:
        rows = stream(CollectionSpider, base=url)
        return export_stream(rows, "controlz-collections", format)

    rows = stream(ProductListSpider, base=url, collection=collection, limit=limit)
    return export_stream(rows, f"controlz-{collection}", format)


@router.get("/product/export")
async def export_product(url: str = "", handle: str = "", format: str = "csv"):
    """One product as a one-row CSV or XLSX download."""
    rows = await run(ProductSpider, base=BASE, url=url, handle=handle)
    return export(rows, rows[0]["handle"] if rows else "controlz-product", format)
