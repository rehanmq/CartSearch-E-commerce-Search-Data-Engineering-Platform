"""Ranking contract shared by HTTP and the offline evaluator."""
from math import log, log1p


def bm25(tf, df, total, length, avg_length):
    return log(1 + (total - df + .5) / (df + .5)) * tf * 2.2 / (
        tf + 1.2 * (.25 + .75 * length / avg_length))


def score(row):
    relevance = .58 * (row["bm25"] / (row["bm25"] + 4)) + .42 * max(0., row["cosine"])
    # Smoothed features are bounded. A weak match cannot win on raw click counts.
    behavior = (.07 * row["ctr"] + .03 * row["cvr"] +
                .05 * min(1., log1p(row["popularity"]) / 5) + .05 * row["pair_ctr"])
    return relevance * (1 + behavior + .08 * (row["inventory"] > 0))


def rerank(rows, k):
    return sorted(rows, key=lambda x: (-score(x), x["product_id"]))[:k]
