"""Shared spiders for Shopify storefronts (grest.in, shop.xtracover.com).

Shopify publishes the catalogue as JSON, so these read those endpoints instead
of parsing HTML:

    /collections.json                        the collection list
    /collections/<handle>/products.json      products, each with its variants
    /products/<handle>.js                    one product, incl. stock per variant
"""

import json
from urllib.parse import parse_qs, urlparse

import scrapy

PAGE_SIZE = 250


def money(value):
    """Shopify sends prices as strings like "65499.00"."""
    if value in (None, ""):
        return None
    number = float(value)
    return int(number) if number.is_integer() else number


def text_of(html):
    """body_html -> plain text."""
    if not html:
        return ""
    return " ".join(" ".join(scrapy.Selector(text=html).css("::text").getall()).split())


def normalize_js(p):
    """The .js endpoint is the same product with prices in paise and flat images."""
    p = dict(p)
    p["body_html"] = p.get("description")
    p["product_type"] = p.get("type")
    p["images"] = [{"src": src} for src in p.get("images", [])]
    for v in p.get("variants", []):
        v["price"] = (v.get("price") or 0) / 100
        v["compare_at_price"] = (
            v["compare_at_price"] / 100 if v.get("compare_at_price") else None
        )
    return p


def variant_row(v, base, handle, option_names):
    price, mrp = money(v.get("price")), money(v.get("compare_at_price"))
    return {
        "variant_id": v.get("id"),
        "title": v.get("title"),
        "options": {
            name: v.get(f"option{i}") for i, name in enumerate(option_names, start=1)
        },
        "price": price,
        "mrp": mrp,
        "discount_percent": round((mrp - price) / mrp * 100) if price and mrp else None,
        "available": v.get("available"),
        "sku": v.get("sku"),
        "url": f"{base}/products/{handle}?variant={v.get('id')}",
    }


def product_data(p, base):
    """One product from any of the Shopify JSON endpoints."""
    handle = p.get("handle")
    option_names = [o["name"] for o in p.get("options", [])]
    variants = [variant_row(v, base, handle, option_names) for v in p.get("variants", [])]
    prices = [v["price"] for v in variants if v["price"] is not None]

    return {
        "id": p.get("id"),
        "title": p.get("title"),
        "handle": handle,
        "url": f"{base}/products/{handle}",
        "vendor": p.get("vendor"),
        "type": p.get("product_type"),
        "tags": p.get("tags") or [],
        "description": text_of(p.get("body_html")),
        "images": [img.get("src") for img in p.get("images", [])],
        "options": {o["name"]: o.get("values", []) for o in p.get("options", [])},
        "price_min": min(prices) if prices else None,
        "price_max": max(prices) if prices else None,
        "in_stock": any(v["available"] for v in variants),
        "published_at": p.get("published_at"),
        "variants": variants,
    }


class CollectionSpider(scrapy.Spider):
    """Step 1: every collection in the store."""

    name = "shopify_collections"

    def __init__(self, base, **kwargs):
        super().__init__(**kwargs)
        self.base = base.rstrip("/")
        self.allowed_domains = [urlparse(self.base).netloc]
        self.start_urls = [f"{self.base}/collections.json?limit={PAGE_SIZE}"]

    def parse(self, response):
        for c in json.loads(response.text).get("collections", []):
            yield {
                "collection": c.get("handle"),
                "title": c.get("title"),
                "products": c.get("products_count"),
                "image": (c.get("image") or {}).get("src"),
                "url": f"{self.base}/collections/{c.get('handle')}",
            }


class ProductListSpider(scrapy.Spider):
    """Step 2: the products of one collection, with their variants."""

    name = "shopify_products"

    def __init__(self, base, collection="", limit=20, **kwargs):
        super().__init__(**kwargs)
        self.base = base.rstrip("/")
        self.allowed_domains = [urlparse(self.base).netloc]
        self.collection = collection
        self.limit = int(limit)
        self.taken = 0
        self.start_urls = [self.page_url(1)]

    def page_url(self, page):
        size = min(self.limit, PAGE_SIZE)
        return f"{self.base}/collections/{self.collection}/products.json?limit={size}&page={page}"

    def parse(self, response, page=1):
        products = json.loads(response.text).get("products", [])
        for p in products:
            if self.taken >= self.limit:
                return
            self.taken += 1
            yield product_data(p, self.base)

        # Shopify pages the collection; keep going while more were asked for.
        if products and self.taken < self.limit:
            yield response.follow(
                self.page_url(page + 1), callback=self.parse, cb_kwargs={"page": page + 1}
            )


class ProductSpider(scrapy.Spider):
    """One product, given its page URL or handle."""

    name = "shopify_product"

    def __init__(self, base, url="", handle="", **kwargs):
        super().__init__(**kwargs)
        self.base = base.rstrip("/")
        self.variant_id = None
        if url:
            parts = urlparse(url)
            self.base = f"{parts.scheme}://{parts.netloc}"
            handle = parts.path.rstrip("/").rsplit("/", 1)[-1]
            wanted = parse_qs(parts.query).get("variant")
            self.variant_id = int(wanted[0]) if wanted else None
        self.allowed_domains = [urlparse(self.base).netloc]
        # .js rather than .json: same product, but it says what is in stock.
        self.start_urls = [f"{self.base}/products/{handle}.js"]

    def parse(self, response):
        item = product_data(normalize_js(json.loads(response.text)), self.base)
        item["selected_variant"] = next(
            (v for v in item["variants"] if v["variant_id"] == self.variant_id), {}
        )
        yield item
