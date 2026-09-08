"""Cashify scraper, both halves of the site.

Sell: brands -> devices of one brand -> variants with prices.
Buy:  brands -> products of one brand -> one product page.
"""

import asyncio
import json
import re
from urllib.parse import urlparse

import scrapy
from fastapi import APIRouter
from scrapy import signals
from scrapy.crawler import AsyncCrawlerRunner
from scrapy.settings import Settings

from app.util.csv import export
from app.util.stream import export_stream, json_stream

router = APIRouter(prefix="/cashify/sell", tags=["cashify-sell"])
buy_router = APIRouter(prefix="/cashify/buy", tags=["cashify-buy"])

SELL_BASE = "https://www.cashify.in/sell-old-mobile-phone"
BUY_BASE = "https://www.cashify.in/buy-refurbished-mobile-phones"

SETTINGS = {
    # No Twisted reactor, so a crawl is just an asyncio task on uvicorn's loop.
    "TWISTED_REACTOR_ENABLED": False,
    "USER_AGENT": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"
    ),
    "ROBOTSTXT_OBEY": True,
    "CONCURRENT_REQUESTS": 8,
    "DOWNLOAD_DELAY": 0.5,
    "LOG_LEVEL": "ERROR",
}


def variant_data(response, device=None):
    """Pull the details off a single variant page."""
    price = response.css('[itemprop="price"]::text').get()
    return {
        "device": device,
        "name": response.css("h2::text").get(""),
        "max_value": int(price) if price else None,
        "currency": response.css('[itemprop="priceCurrency"]::text').get(),
        # data-src is the full image; src is a blurred placeholder.
        "image": response.css('[itemprop="image"]::attr(data-src)').get()
        or response.css('[itemprop="image"]::attr(src)').get(),
        "details": [
            " ".join("".join(d.css("::text").getall()).split())
            for d in response.css('[itemprop="additionalProperty"]')
        ],
        "breadcrumbs": [
            c.strip()
            for c in response.css('[itemprop="itemListElement"] [itemprop="name"]::text').getall()
        ],
        "url": response.url,
    }


class BrandSpider(scrapy.Spider):
    """Step 1: the brands page, <base>/brands"""

    name = "cashify_brands"
    allowed_domains = ["cashify.in"]

    def __init__(self, base=SELL_BASE, **kwargs):
        super().__init__(**kwargs)
        base = base.rstrip("/")
        # e.g. "/sell-old-mobile-phone/sell-" - keeps out other categories.
        self.prefix = urlparse(base).path + "/sell-"
        self.start_urls = [f"{base}/brands"]

    def parse(self, response):
        # a[title] picks the grid cards; the nav has untitled links to the same pages.
        for card in response.css('a[title][href*="/sell-"]'):
            href = card.attrib["href"]
            if not href.startswith(self.prefix):
                continue
            yield {
                "brand": href.rsplit("/sell-", 1)[-1],
                "name": card.css("span::text").get(""),
                "url": response.urljoin(href),
            }


class DeviceSpider(scrapy.Spider):
    """Step 2: one brand page -> its devices and their variant URLs."""

    name = "cashify_devices"
    allowed_domains = ["cashify.in"]

    def __init__(self, base=SELL_BASE, brand="apple", limit=20, **kwargs):
        super().__init__(**kwargs)
        self.limit = int(limit)
        self.start_urls = [f"{base}/sell-{brand}"]

    def parse(self, response):
        for card in response.css('a[title][href*="/used-"]')[: self.limit]:
            yield response.follow(
                card.attrib["href"],
                callback=self.parse_device,
                cb_kwargs={"image": card.css("img::attr(src)").get()},
            )

    def parse_device(self, response, image):
        yield {
            "name": response.css("h1::text").get("").removeprefix("Sell Old "),
            "url": response.url,
            "image": image,
            "variants": [
                {
                    "id": li.attrib["id"].removeprefix("variant-"),
                    "name": li.css("span::text").get(""),
                    "url": response.urljoin(li.css("a::attr(href)").get("")),
                }
                for li in response.css('li[id^="variant-"]')
            ],
        }


class VariantSpider(scrapy.Spider):
    """Step 3: brand page -> device pages -> variant pages with prices."""

    name = "cashify_variants"
    allowed_domains = ["cashify.in"]

    def __init__(self, base=SELL_BASE, brand="apple", limit=20, **kwargs):
        super().__init__(**kwargs)
        self.limit = int(limit)
        self.start_urls = [f"{base}/sell-{brand}"]

    def parse(self, response):
        for card in response.css('a[title][href*="/used-"]')[: self.limit]:
            yield response.follow(
                card.attrib["href"],
                callback=self.parse_device,
                cb_kwargs={"device": card.css("span::text").get("")},
            )

    def parse_device(self, response, device):
        hrefs = response.css('li[id^="variant-"] a::attr(href)').getall()
        if not hrefs:
            # No variants (laptops, for one) - the device page holds the price.
            yield variant_data(response, device)
        for href in hrefs:
            yield response.follow(
                href, callback=self.parse_variant, cb_kwargs={"device": device}
            )

    def parse_variant(self, response, device):
        yield variant_data(response, device)


class VariantPageSpider(scrapy.Spider):
    """One variant page, given its URL."""

    name = "cashify_variant_page"
    allowed_domains = ["cashify.in"]

    def __init__(self, url, **kwargs):
        super().__init__(**kwargs)
        self.start_urls = [url]

    def parse(self, response):
        yield variant_data(response)


async def stream(spider, **kwargs):
    """Yield items as the crawl scrapes them, so a caller can send them on."""
    queue = asyncio.Queue()

    def collect(item, response, spider):
        queue.put_nowait(dict(item))

    runner = AsyncCrawlerRunner(Settings(SETTINGS))
    crawler = runner.create_crawler(spider)
    # weak=False, or Scrapy drops this receiver before the first item arrives.
    crawler.signals.connect(collect, signal=signals.item_scraped, weak=False)
    crawl = runner.crawl(crawler, **kwargs)

    while True:
        nxt = asyncio.ensure_future(queue.get())
        done, _ = await asyncio.wait({nxt, crawl}, return_when=asyncio.FIRST_COMPLETED)
        if nxt in done:
            yield nxt.result()
            continue
        nxt.cancel()
        while not queue.empty():  # whatever landed while the crawl was closing
            yield queue.get_nowait()
        await crawl  # re-raise anything the crawl failed with
        return


async def run(spider, **kwargs):
    """Run one spider and return all its items."""
    return [item async for item in stream(spider, **kwargs)]


@router.get("")
async def scrape(url: str = SELL_BASE, brand: str = "", limit: int = 20):
    """No brand yet -> the brand list.  Brand given -> scrape that brand."""
    if not brand:
        head = {"step": "brands", "url": url}
        return json_stream(head, "brands", stream(BrandSpider, base=url))

    head = {"step": "variants", "url": url, "brand": brand}
    rows = stream(VariantSpider, base=url, brand=brand, limit=limit)
    return json_stream(head, "variants", rows)


@router.get("/devices")
async def get_devices(brand: str, url: str = SELL_BASE, limit: int = 20):
    """Devices and their variant URLs - no prices, so it is much faster."""
    rows = stream(DeviceSpider, base=url, brand=brand, limit=limit)
    return json_stream({"brand": brand}, "devices", rows)


@router.get("/variant")
async def get_variant(url: str):
    """One variant page."""
    items = await run(VariantPageSpider, url=url)
    return items[0] if items else {}


@router.get("/brands")
async def get_brands(url: str = SELL_BASE):
    """Just the brand list."""
    return json_stream({"url": url}, "brands", stream(BrandSpider, base=url))


@router.get("/brands/{brand}")
async def get_brand_devices(brand: str, url: str = SELL_BASE, limit: int = 20):
    """Devices of one brand, with their variant URLs."""
    rows = stream(DeviceSpider, base=url, brand=brand, limit=limit)
    return json_stream({"brand": brand}, "devices", rows)


@router.get("/brands/{brand}/variants")
async def get_brand_variants(brand: str, url: str = SELL_BASE, limit: int = 20):
    """Every variant of one brand, with prices."""
    rows = stream(VariantSpider, base=url, brand=brand, limit=limit)
    return json_stream({"brand": brand}, "variants", rows)


# ---------------------------------------------------------------------------
# Buy side
# ---------------------------------------------------------------------------


def unescape(text):
    """The Next.js payload is JSON escaped inside <script> tags."""
    return (
        text.replace('\\"', '"')
        .replace("\u003c", "<")
        .replace("\u003e", ">")
        .replace("\u0026", "&")
    )


def json_block(text, marker):
    """Grab the whole JSON object that `marker` sits inside."""
    i = text.find(marker)
    if i < 0:
        return {}
    depth = 0
    for start in range(i, -1, -1):
        if text[start] == "}":
            depth += 1
        elif text[start] == "{":
            if depth == 0:
                break
            depth -= 1
    depth = 0
    for end in range(start, len(text)):
        if text[end] == "{":
            depth += 1
        elif text[end] == "}":
            depth -= 1
            if depth == 0:
                try:
                    return json.loads(text[start : end + 1])
                except ValueError:
                    return {}
    return {}


def payload_products(text):
    """Listing cards carry no links, but Next.js ships the product JSON in the page."""
    text = unescape(text)
    for m in re.finditer(r'"productId":"prod-', text):
        start = text.rfind("{", 0, m.start())
        depth = 0
        for i in range(start, len(text)):
            if text[i] == "{":
                depth += 1
            elif text[i] == "}":
                depth -= 1
                if depth == 0:
                    try:
                        yield json.loads(text[start : i + 1])
                    except ValueError:
                        pass
                    break


def list_price(offer):
    """The struck-through MRP, kept next to the selling price."""
    for spec in offer.get("priceSpecification", []):
        if "ListPrice" in str(spec.get("priceType", "")):
            return int(spec["price"])
    return None


class BuyBrandSpider(scrapy.Spider):
    """Step 1: the buy hub -> its brand pages."""

    name = "cashify_buy_brands"
    allowed_domains = ["cashify.in"]

    def __init__(self, base=BUY_BASE, **kwargs):
        super().__init__(**kwargs)
        base = base.rstrip("/")
        self.path = urlparse(base).path
        self.start_urls = [base]

    def parse(self, response):
        seen = set()
        for link in response.css(f'a[href^="{self.path}/"]'):
            href = link.attrib["href"]
            slug = href[len(self.path) + 1 :]
            if "/" in slug or "renewed-" in slug or slug in seen:
                continue
            seen.add(slug)
            text = " ".join("".join(link.css("::text").getall()).split())
            yield {
                "brand": slug,
                "name": text or link.css("img::attr(alt)").get() or slug.replace("-", " ").title(),
                "url": response.urljoin(href),
            }


class BuyListSpider(scrapy.Spider):
    """Step 2: one brand page -> the products on it."""

    name = "cashify_buy_list"
    allowed_domains = ["cashify.in"]

    def __init__(self, base=BUY_BASE, brand="apple", limit=20, **kwargs):
        super().__init__(**kwargs)
        self.limit = int(limit)
        self.start_urls = [f"{base.rstrip('/')}/{brand}"]

    def parse(self, response):
        seen = set()
        for p in payload_products(response.text):
            slug = p.get("slug")
            if not slug or slug in seen:
                continue
            seen.add(slug)
            yield {
                "name": p.get("productName"),
                "price": p.get("salePrice") or p.get("effectivePrice"),
                "mrp": p.get("mrp"),
                "image": p.get("image"),
                "rating": p.get("averageRating"),
                "ratings": p.get("totalRatings"),
                "emi": p.get("emiAmount"),
                "product_id": p.get("productId"),
                "url": response.urljoin(slug),
            }
            if len(seen) >= self.limit:
                return


def highlights(detail):
    """Bullet list Cashify ships as an HTML string on the chosen condition."""
    for f in detail.get("filters", []):
        for value in f.get("values", []):
            for meta in value.get("metaData") or []:
                if meta.get("html"):
                    return [
                        t.strip()
                        for t in scrapy.Selector(text=meta["html"]).css("li::text").getall()
                        if t.strip()
                    ]
    return []


def variant_row(v, page_url, group_id):
    if not v:
        return {}
    return {
        "variant_id": v.get("variantId"),
        "sku": v.get("sku"),
        "condition": v.get("grade"),
        "ram": v.get("ram"),
        "storage": v.get("storage"),
        "color": v.get("color"),
        "price": v.get("sellingPrice"),
        "mrp": v.get("mrp"),
        "stock": v.get("availableInventory"),
        "warranty_months": v.get("warrantyDuration"),
        "sale": v.get("saleTitle"),
        "url": f"{page_url}/sale/{v.get('variantId')}?productId={group_id}",
    }


def product_data(response):
    """Everything on a product page: ld+json for the offer, the payload for the rest."""
    data = json.loads(response.css('script[type="application/ld+json"]::text').get("[]"))
    blocks = {d["@type"]: d for d in (data if isinstance(data, list) else [data])}
    product = blocks.get("Product", {})
    group = blocks.get("ProductGroup", {})
    offer = product.get("offers", {})
    rating = product.get("aggregateRating", {})

    detail = json_block(unescape(response.text), '"filters":[')
    group_id = group.get("productGroupID")
    page_url = group.get("url") or response.url.split("/sale/")[0]
    variants = detail.get("variantResponseDTOS", [])
    current = next((v for v in variants if v.get("sku") == product.get("sku")), {})
    warranty = current.get("extendedWarrantyDetail", {})

    price = int(offer["price"]) if offer.get("price") else None
    mrp = list_price(offer)
    emi = re.search(r"₹([\d,]+)/month", response.text)

    return {
        "name": product.get("name") or group.get("name"),
        "description": product.get("description"),
        "summary": group.get("disambiguatingDescription"),
        "brand": (product.get("brand") or {}).get("name"),
        "model": product.get("model"),
        "sku": product.get("sku"),
        "product_id": group_id,
        "url": response.url,
        "price": price,
        "mrp": mrp,
        "discount_percent": round((mrp - price) / mrp * 100) if price and mrp else None,
        "currency": offer.get("priceCurrency"),
        "emi_per_month": int(emi.group(1).replace(",", "")) if emi else None,
        "availability": (offer.get("availability") or "").rsplit("/", 1)[-1],
        "condition": (offer.get("itemCondition") or "").rsplit("/", 1)[-1],
        "price_valid_until": offer.get("priceValidUntil"),
        "seller": (offer.get("seller") or {}).get("name"),
        "rating": rating.get("ratingValue"),
        "ratings_count": rating.get("ratingCount"),
        "images": product.get("image") or [],
        "video": current.get("previewVideoUrl"),
        "breadcrumbs": [
            c["name"] for c in blocks.get("BreadcrumbList", {}).get("itemListElement", [])
        ],
        "highlights": highlights(detail),
        "options": {
            f["displayName"]: [v["label"] for v in f.get("values", [])]
            for f in detail.get("filters", [])
        },
        "colors": [
            {"name": c.get("colorName"), "code": c.get("colorCode")}
            for c in detail.get("color", [])
        ],
        "specs": {p["name"]: p["value"] for p in product.get("additionalProperty", [])},
        "warranty": {
            "months": current.get("warrantyDuration"),
            "type": (detail.get("source") or [None])[0],
            "return_days": detail.get("returnPeriod"),
            "note": warranty.get("info"),
            "extended_months": warranty.get("duration"),
            "extended_price": warranty.get("amount"),
        },
        "coupons": [
            {
                "code": c.get("couponCode"),
                "description": c.get("description"),
                "percent": c.get("couponPercentage"),
            }
            for c in detail.get("seoCoupons") or []
        ],
        "membership": detail.get("membershipDetail"),
        "selected_variant": variant_row(current, page_url, group_id),
        "variants": [variant_row(v, page_url, group_id) for v in variants],
    }


def product_links(response, limit):
    """Product URLs on a brand listing page."""
    seen = []
    for p in payload_products(response.text):
        slug = p.get("slug")
        if slug and slug not in seen:
            seen.append(slug)
            if len(seen) >= limit:
                break
    return [response.urljoin(s) for s in seen]


class BuyFullSpider(scrapy.Spider):
    """Step 2 in full: brand page -> every product page on it."""

    name = "cashify_buy_full"
    allowed_domains = ["cashify.in"]

    def __init__(self, base=BUY_BASE, brand="apple", limit=20, **kwargs):
        super().__init__(**kwargs)
        self.limit = int(limit)
        self.start_urls = [f"{base.rstrip('/')}/{brand}"]

    def parse(self, response):
        for url in product_links(response, self.limit):
            yield response.follow(url, callback=self.parse_product)

    def parse_product(self, response):
        yield product_data(response)


class BuyProductSpider(scrapy.Spider):
    """One product page, given its URL."""

    name = "cashify_buy_product"
    allowed_domains = ["cashify.in"]

    def __init__(self, url, **kwargs):
        super().__init__(**kwargs)
        self.start_urls = [url]

    def parse(self, response):
        yield product_data(response)


@buy_router.get("")
async def buy_scrape(url: str = BUY_BASE, brand: str = "", limit: int = 20):
    """No brand yet -> the brand list.  Brand given -> that brand's products."""
    if not brand:
        head = {"step": "brands", "url": url}
        return json_stream(head, "brands", stream(BuyBrandSpider, base=url))

    head = {"step": "products", "url": url, "brand": brand}
    rows = stream(BuyFullSpider, base=url, brand=brand, limit=limit)
    return json_stream(head, "products", rows)


@buy_router.get("/brands")
async def buy_brands(url: str = BUY_BASE):
    """Just the brand list."""
    return json_stream({"url": url}, "brands", stream(BuyBrandSpider, base=url))


@buy_router.get("/brands/{brand}")
async def buy_products(brand: str, url: str = BUY_BASE, limit: int = 20):
    """Products of one brand."""
    rows = stream(BuyListSpider, base=url, brand=brand, limit=limit)
    return json_stream({"brand": brand}, "products", rows)


@buy_router.get("/product")
async def buy_product(url: str):
    """One product page, with its specs and variants."""
    items = await run(BuyProductSpider, url=url)
    return items[0] if items else {}


@router.get("/export")
async def export_sell(url: str = SELL_BASE, brand: str = "", limit: int = 20, format: str = "csv"):
    """The same rows as GET /cashify/sell, as a CSV or XLSX download."""
    if not brand:
        rows = stream(BrandSpider, base=url)
        return export_stream(rows, "cashify-sell-brands", format)

    rows = stream(VariantSpider, base=url, brand=brand, limit=limit)
    return export_stream(rows, f"cashify-sell-{brand}", format)


@buy_router.get("/export")
async def export_buy(url: str = BUY_BASE, brand: str = "", limit: int = 20, format: str = "csv"):
    """The same rows as GET /cashify/buy, as a CSV or XLSX download."""
    if not brand:
        rows = stream(BuyBrandSpider, base=url)
        return export_stream(rows, "cashify-buy-brands", format)

    rows = stream(BuyFullSpider, base=url, brand=brand, limit=limit)
    return export_stream(rows, f"cashify-buy-{brand}", format)


@router.get("/variant/export")
async def export_variant(url: str, format: str = "csv"):
    """One variant page as a one-row CSV or XLSX download."""
    rows = await run(VariantPageSpider, url=url)
    return export(rows, url.rstrip("/").rsplit("/", 1)[-1] or "variant", format)


@buy_router.get("/product/export")
async def export_buy_product(url: str, format: str = "csv"):
    """One product page as a one-row CSV or XLSX download."""
    rows = await run(BuyProductSpider, url=url)
    return export(rows, url.split("?")[0].rstrip("/").rsplit("/", 1)[-1] or "product", format)
