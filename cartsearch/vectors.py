"""Two explicit vector spaces. An index must never mix encoders."""
import math
import os
import random
from functools import lru_cache

from .domain import KINDS

MODEL = "sentence-transformers/all-MiniLM-L6-v2"
DIM = 384
INTENTS = {word: f"intent:{i}" for i, (kind, _, description) in enumerate(KINDS)
           for word in (kind + " " + description).split()}
INTENTS.update({"sprinting": "intent:0", "cappuccino": "intent:2", "rucksacks": "intent:3",
                "illuminate": "intent:4", "bicycling": "intent:16", "moisturizing": "intent:19"})


@lru_cache(maxsize=4096)
def basis(word):
    r = random.Random(word)
    return tuple(r.choice((-1, 1)) for _ in range(DIM))


@lru_cache(maxsize=12000)
def concept(text):
    """Offline test double. Seeded projection of hand-authored retail concepts."""
    terms = [INTENTS.get(w, w) for w in text.split() if not w.isdigit()]
    if not terms:
        terms = [text]
    parts = [basis(w) for w in sorted(set(terms))]
    vec = list(map(sum, zip(*parts)))
    length = math.sqrt(sum(v*v for v in vec)) or 1
    return [v/length for v in vec]


@lru_cache(maxsize=1)
def model():
    from fastembed import TextEmbedding
    return TextEmbedding(model_name=MODEL, threads=2, cache_dir=os.getenv("FASTEMBED_CACHE_PATH"))


def embed(texts, encoder):
    if encoder == "concept":
        return [concept(t) for t in texts]
    if encoder != "minilm":
        raise ValueError("Expected minilm or concept")
    return [v.tolist() for v in model().embed(texts, batch_size=64)]


def semantic_text(title):
    # Series numbers are lexical identifiers and add no semantic information.
    return title.rsplit(" ", 1)[0] if title.split()[-1].isdigit() else title
