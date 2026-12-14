"""Deterministic full snapshots, search result lists and attributed actions."""
import random
import time
from datetime import datetime, timezone

from .domain import BRANDS, COLORS, KINDS, LINES


def product(pid, version=1):
    i = pid - 1
    kind, category, description = KINDS[i % len(KINDS)]
    brand = BRANDS[(i // 20) % 10]
    color = COLORS[(i // 200) % 10]
    line = LINES[(i // 2000) % 5]
    model = 100 + i // 10000
    r = random.Random(pid * 7919 + version)
    return dict(product_id=pid, version=version, brand=brand.title(), category=category,
                title=f"  {brand.title()}  {color} {kind.title()} - {line} {model} ",
                description=description, inventory=0 if r.random() < .09 else r.randint(1, 180),
                currency=r.choice(["USD", "USD", "USD", "EUR", "GBP"]),
                price=f"{r.randint(799, 39099) / 100:.2f}")


def event(request_id, user_id, ts, kind, query, ids):
    return dict(event_id=f"{request_id}-{kind}", request_id=request_id, user_id=user_id,
                event_time=ts, kind=kind, query=query, products=ids)


def traffic(n, searches, seed, end, prefix):
    if n < 200:
        raise ValueError("At least 200 products required")
    r = random.Random(seed)
    for i in range(searches):
        k = r.randrange(len(KINDS))
        kind, _, desc = KINDS[k]
        query = r.choice([kind, kind, kind, desc.split()[0]])
        # Intent-matched exposures with one exploratory item and some head bias.
        pool = range(1 + k, n + 1, len(KINDS))
        ids = r.sample(pool, 6)
        if r.random() < .6:
            ids = list(dict.fromkeys([pool[0]] + ids))
        ids = ids[:5]
        explore = r.randint(1, n)
        if explore not in ids:
            ids[-1] = explore
        req = f"{prefix}-{i}"
        user = f"u{r.randrange(max(2, searches // 20))}"
        ts = end - 180 - r.randrange(14 * 86400)
        yield event(req, user, ts, "search", query, ids)
        if r.random() < .43:
            clicked = r.choices(ids, [48, 25, 15, 10, 2])[0]
            yield event(req, user, ts + 12, "click", query, [clicked])
            if r.random() < .14:
                yield event(req, user, ts + 90, "purchase", query, [clicked])


def seed():
    from .settings import PRODUCTS, SEARCHES
    from .lake import append, envelope
    import os
    end = int(os.getenv("SEED_EPOCH") or time.time())
    key = datetime.fromtimestamp(end, timezone.utc).date().isoformat()
    append("catalog", (envelope(product(i)) for i in range(1, PRODUCTS + 1)), f"base-{PRODUCTS}")
    append("events", (envelope(e) for e in traffic(PRODUCTS, SEARCHES, 42, end,
           f"seed-{key}-{PRODUCTS}-{SEARCHES}")), f"seed-{key}-{PRODUCTS}-{SEARCHES}")
    print(f"Bronze ready: {PRODUCTS} products, {SEARCHES} searches plus actions")


if __name__ == "__main__":
    seed()
