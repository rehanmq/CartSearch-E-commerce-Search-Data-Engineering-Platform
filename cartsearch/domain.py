"""Shared catalog contract, analyzer and query transformation."""
from decimal import Decimal, ROUND_HALF_UP
from functools import lru_cache
import re

# Product kind, department and customer intent (also used as free text).
KINDS = [
    ("running shoes", "sports", "jogging marathon athletic footwear"),
    ("wireless headphones", "audio", "bluetooth music noise cancelling"),
    ("coffee maker", "kitchen", "brew morning espresso"),
    ("hiking backpack", "outdoors", "trekking trail daypack"),
    ("desk lamp", "home", "reading light office"),
    ("yoga mat", "sports", "pilates exercise stretching"),
    ("smart watch", "electronics", "fitness wrist tracker"),
    ("water bottle", "outdoors", "hydration insulated flask"),
    ("gaming mouse", "electronics", "computer precision pointer"),
    ("travel suitcase", "travel", "rolling luggage cabin"),
    ("rain jacket", "apparel", "weatherproof coat waterproof"),
    ("hair dryer", "beauty", "blow drying styling"),
    ("chef knife", "kitchen", "chopping vegetables cooking"),
    ("office chair", "home", "ergonomic seating lumbar"),
    ("phone charger", "electronics", "usb power adapter"),
    ("bath towel", "home", "shower cotton absorbent"),
    ("bike helmet", "sports", "cycling head protection"),
    ("camping tent", "outdoors", "overnight shelter hiking"),
    ("portable speaker", "audio", "music bluetooth loudspeaker"),
    ("face cream", "beauty", "skin moisturizer skincare"),
]
BRANDS = "alder beacon cove drift ember flux grove haven ion juniper".split()
COLORS = "red blue green black white gray amber pink teal navy".split()
LINES = "core plus pro air max".split()
FX = {"USD": Decimal("1.00"), "EUR": Decimal("1.08"), "GBP": Decimal("1.26")}
ALIASES = {
    "sneakers": "running shoes", "trainers": "running shoes", "grey": "gray",
    "headphons": "headphones", "headpones": "headphones", "wireles": "wireless",
    "cofee": "coffee", "backpak": "backpack", "suitcases": "suitcase",
    "rucksack": "backpack", "sneekers": "running shoes", "earphones": "headphones",
    "moisturiser": "moisturizer", "smartwatch": "smart watch", "joggers": "running shoes",
}
COLOR_PATTERN = r"\b(" + "|".join(COLORS) + r")\b"
STOP = set("a an the for with of and to i want need my".split())


def clean(value: str) -> str:
    return " ".join(re.findall("[a-z0-9]+", value.lower()))


@lru_cache(maxsize=4096)
def analyze(value: str) -> str:
    return " ".join(ALIASES.get(t, t) for t in clean(value).split() if t not in STOP)


def usd(price, currency):
    return (Decimal(str(price)) * FX[currency]).quantize(Decimal("0.01"), ROUND_HALF_UP)


def normalize(raw):
    """Mirror of the native Spark expressions for single Kafka product updates."""
    for field in ("product_id", "version", "inventory"):
        if type(raw[field]) is not int or raw[field] > 2**63 - 1:
            raise ValueError(f"Invalid {field}")
    if not re.fullmatch(r"[0-9]{1,12}(?:[.][0-9]{1,4})?", str(raw["price"])):
        raise ValueError("Invalid decimal price")
    title = clean(raw["title"])
    color = re.search(COLOR_PATTERN, title)
    price = usd(raw["price"], raw["currency"])
    if (not color or not title or not clean(raw["brand"]) or not clean(raw["category"])
            or not clean(raw["description"]) or not 0 < price <= 1000000
            or not 0 <= raw["inventory"] <= 1000000 or raw["product_id"] < 1
            or raw["version"] < 1):
        raise ValueError("Invalid product")
    return dict(product_id=raw["product_id"], title=title, color=color[1],
                category=clean(raw["category"]), brand=clean(raw["brand"]),
                price_usd=price, inventory=raw["inventory"], version=raw["version"],
                description=clean(raw["description"]))


def document(row):
    return f'{row["title"]} {row["category"]} {row["description"]}'
