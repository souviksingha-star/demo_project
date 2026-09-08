"""XtraCover sell side: brands -> devices -> variants -> the quote for a variant.

The device list is not in the brand page HTML; the page pulls it from a partial
(Device/_CategoryBrandWiseBaseModels), so DeviceSpider requests that directly.
Everything else is plain server-rendered markup.
"""

import re

import scrapy
from fastapi import APIRouter

from app.scrapy_core.cashify import run, stream
from app.util.csv import export
from app.util.stream import export_stream, json_stream
from app.scrapy_core.shopify import CollectionSpider, ProductListSpider, ProductSpider

router = APIRouter(prefix="/xtracover/sell", tags=["xtracover-sell"])

BASE = "https://www.xtracover.com/sell"
DEVICE_LIST = f"{BASE}/Device/_CategoryBrandWiseBaseModels"


def rupees(text):
    """"₹119,300" -> 119300"""
    digits = re.sub(r"[^\d]", "", text or "")
    return int(digits) if digits else None


def ld_field(text, key):
    """The page's ld+json leaves URLs unquoted, so it cannot be json.loads'd."""
    m = re.search(rf'"{key}"\s*:\s*"([^"]*)"', text)
    return m.group(1) if m else None


def ld_brand(text):
    """brand is a nested object: "brand": {"@type": "Brand", "name": "Apple"}"""
    m = re.search(r'"brand"\s*:\s*\{[^}]*"name"\s*:\s*"([^"]+)"', text)
    return m.group(1) if m else None


def variant_data(response):
    """One variant page: the quote XtraCover shows for it."""
    return {
        "name": (response.css("h3::text").get("") or "").strip(),
        "max_value": rupees(response.css(".custom-price::text").get()),
        "currency": ld_field(response.text, "priceCurrency"),
        "image": ld_field(response.text, "image"),
        "brand": ld_brand(response.text),
        "category": ld_field(response.text, "category"),
        "condition": (ld_field(response.text, "itemCondition") or "").rsplit("/", 1)[-1],
        "description": response.css('meta[name="description"]::attr(content)').get(),
        "url": response.url,
    }


class BrandSpider(scrapy.Spider):
    """Step 1: the brands XtraCover buys in a category."""

    name = "xtracover_brands"
    allowed_domains = ["xtracover.com"]

    def __init__(self, category="mobiles", **kwargs):
        super().__init__(**kwargs)
        self.category = category
        self.start_urls = [f"{BASE}/{category}"]

    def parse(self, response):
        for link in response.css("a.lnkBrand"):
            slug = link.attrib.get("data-bname")
            yield {
                "brand": slug,
                "name": link.css("img::attr(alt)").get(""),
                "image": link.css("img::attr(src)").get(),
                "category": link.attrib.get("data-cname", self.category),
                "url": f"{BASE}/{self.category}/{slug}",
            }


class DeviceSpider(scrapy.Spider):
    """Step 2: the devices of one brand, from the partial the page loads."""

    name = "xtracover_devices"
    allowed_domains = ["xtracover.com"]

    def __init__(self, category="mobiles", brand="apple", limit=20, **kwargs):
        super().__init__(**kwargs)
        self.limit = int(limit)
        self.start_urls = [
            f"{DEVICE_LIST}?category={category}&brand={brand}&searchkeyword="
        ]

    def parse(self, response):
        for link in response.css("a.lnkBaseModel")[: self.limit]:
            slug = link.attrib.get("data-bname")
            yield {
                "device": slug,
                "name": link.attrib.get("data-base-model", ""),
                "url": f"{BASE}/{slug}",
            }


class DeviceVariantSpider(DeviceSpider):
    """Step 3: each device page -> the storage variants on it."""

    name = "xtracover_device_variants"

    def parse(self, response):
        for link in response.css("a.lnkBaseModel")[: self.limit]:
            yield response.follow(
                f"{BASE}/{link.attrib.get('data-bname')}",
                callback=self.parse_device,
                cb_kwargs={"name": link.attrib.get("data-base-model", "")},
            )

    def parse_device(self, response, name):
        yield {
            "device": response.url.rsplit("/", 1)[-1],
            "name": name,
            "url": response.url,
            "variants": [
                {
                    "name": v.attrib.get("data-vname"),
                    "slug": v.attrib.get("data-pname"),
                    "url": f"{BASE}/{v.attrib.get('data-pname')}",
                }
                for v in response.css("a.lnkModelVariant")
            ],
        }


class QuoteSpider(DeviceVariantSpider):
    """Step 4: follow every variant page and read its quote."""

    name = "xtracover_quotes"

    def parse_device(self, response, name):
        for v in response.css("a.lnkModelVariant"):
            yield response.follow(
                f"{BASE}/{v.attrib.get('data-pname')}",
                callback=self.parse_variant,
                cb_kwargs={"device": name},
            )

    def parse_variant(self, response, device):
        item = variant_data(response)
        item["device"] = device
        yield item


class VariantPageSpider(scrapy.Spider):
    """One variant page, given its URL."""

    name = "xtracover_variant_page"
    allowed_domains = ["xtracover.com"]

    def __init__(self, url, **kwargs):
        super().__init__(**kwargs)
        self.start_urls = [url]

    def parse(self, response):
        yield variant_data(response)


@router.get("")
async def scrape(category: str = "mobiles", brand: str = "", limit: int = 20):
    """No brand yet -> the brand list.  Brand given -> its variants with quotes."""
    if not brand:
        head = {"step": "brands", "category": category}
        return json_stream(head, "brands", stream(BrandSpider, category=category))

    head = {"step": "quotes", "category": category, "brand": brand}
    rows = stream(QuoteSpider, category=category, brand=brand, limit=limit)
    return json_stream(head, "quotes", rows)


@router.get("/brands")
async def get_brands(category: str = "mobiles"):
    """Just the brand list."""
    rows = stream(BrandSpider, category=category)
    return json_stream({"category": category}, "brands", rows)


@router.get("/brands/{brand}")
async def get_devices(brand: str, category: str = "mobiles", limit: int = 20):
    """Devices of one brand - no variants, so it is one request."""
    rows = stream(DeviceSpider, category=category, brand=brand, limit=limit)
    return json_stream({"brand": brand}, "devices", rows)


@router.get("/brands/{brand}/variants")
async def get_device_variants(brand: str, category: str = "mobiles", limit: int = 20):
    """Devices with their variant URLs - no quotes."""
    rows = stream(DeviceVariantSpider, category=category, brand=brand, limit=limit)
    return json_stream({"brand": brand}, "devices", rows)


@router.get("/brands/{brand}/quotes")
async def get_quotes(brand: str, category: str = "mobiles", limit: int = 20):
    """Every variant of the brand, with its quote."""
    rows = stream(QuoteSpider, category=category, brand=brand, limit=limit)
    return json_stream({"brand": brand}, "quotes", rows)


@router.get("/variant")
async def get_variant(url: str):
    """One variant page."""
    items = await run(VariantPageSpider, url=url)
    return items[0] if items else {}


# --- buy side: shop.xtracover.com is a Shopify store ------------------------

buy_router = APIRouter(prefix="/xtracover/buy", tags=["xtracover-buy"])

SHOP = "https://shop.xtracover.com"


@buy_router.get("")
async def buy(url: str = SHOP, collection: str = "", limit: int = 20):
    """No collection yet -> the collection list.  One given -> its products."""
    if not collection:
        head = {"step": "collections", "url": url}
        return json_stream(head, "collections", stream(CollectionSpider, base=url))

    head = {"step": "products", "url": url, "collection": collection}
    rows = stream(ProductListSpider, base=url, collection=collection, limit=limit)
    return json_stream(head, "products", rows)


@buy_router.get("/collections")
async def buy_collections(url: str = SHOP):
    """Just the collection list."""
    return json_stream({"url": url}, "collections", stream(CollectionSpider, base=url))


@buy_router.get("/collections/{collection}")
async def buy_products(collection: str, url: str = SHOP, limit: int = 20):
    """Products of one collection."""
    rows = stream(ProductListSpider, base=url, collection=collection, limit=limit)
    return json_stream({"collection": collection}, "products", rows)


@buy_router.get("/product")
async def buy_product(url: str = "", handle: str = ""):
    """One product, by page URL (?variant=... is honoured) or by handle."""
    items = await run(ProductSpider, base=SHOP, url=url, handle=handle)
    return items[0] if items else {}


@router.get("/export")
async def export_sell(category: str = "mobiles", brand: str = "", limit: int = 20, format: str = "csv"):
    """The same rows as GET /xtracover/sell, as a CSV or XLSX download."""
    if not brand:
        rows = stream(BrandSpider, category=category)
        return export_stream(rows, "xtracover-sell-brands", format)

    rows = stream(QuoteSpider, category=category, brand=brand, limit=limit)
    return export_stream(rows, f"xtracover-sell-{brand}", format)


@buy_router.get("/export")
async def export_buy(url: str = SHOP, collection: str = "", limit: int = 20, format: str = "csv"):
    """The same rows as GET /xtracover/buy, as a CSV or XLSX download."""
    if not collection:
        rows = stream(CollectionSpider, base=url)
        return export_stream(rows, "xtracover-buy-collections", format)

    rows = stream(ProductListSpider, base=url, collection=collection, limit=limit)
    return export_stream(rows, f"xtracover-buy-{collection}", format)


@router.get("/variant/export")
async def export_variant(url: str, format: str = "csv"):
    """One variant page as a one-row CSV or XLSX download."""
    rows = await run(VariantPageSpider, url=url)
    return export(rows, url.rstrip("/").rsplit("/", 1)[-1] or "variant", format)


@buy_router.get("/product/export")
async def export_buy_product(url: str = "", handle: str = "", format: str = "csv"):
    """One product as a one-row CSV or XLSX download."""
    rows = await run(ProductSpider, base=SHOP, url=url, handle=handle)
    return export(rows, rows[0]["handle"] if rows else "product", format)
