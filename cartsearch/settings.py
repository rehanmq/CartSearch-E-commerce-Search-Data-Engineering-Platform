import json
import os

LAKE = os.getenv("LAKE_URI", "/lake").rstrip("/")
DSN = os.getenv("DATABASE_URL", "")
BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
KAFKA = {"bootstrap.servers": BROKERS, **json.loads(os.getenv("KAFKA_OPTIONS") or "{}")}
TOPICS = {"catalog": os.getenv("PRODUCT_TOPIC", "products.v1"),
          "events": os.getenv("EVENT_TOPIC", "events.v1")}
PRODUCTS = int(os.getenv("PRODUCT_COUNT", "50000"))
SEARCHES = int(os.getenv("SEARCH_COUNT", "25000"))
ENCODER = os.getenv("ENCODER", "minilm")
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[2]")
