"""Full-corpus reference run or HTTP evaluation, with disjoint training and label sources."""
from collections import Counter, defaultdict
from dataclasses import dataclass
from math import log2
import argparse
import json
import platform
import time
from urllib.parse import urlencode
from urllib.request import urlopen

from .domain import BRANDS, COLORS, KINDS, LINES, analyze, document, normalize
from .generate import product, traffic
from .rank import bm25, rerank
from .vectors import concept, semantic_text

N = 50000
END = 1796083200
PARAPHRASES = ["sprinting", "music", "cappuccino", "rucksacks", "illuminate",
               "stretching", "wrist tracker", "flask", "precision pointer", "luggage",
               "coat", "styling", "chopping", "lumbar", "usb adapter", "absorbent",
               "bicycling", "shelter", "loudspeaker", "moisturizing"]


@dataclass
class Case:
    query: str
    relevant: set[int]


def cases():
    # Exhaustive binary judgments from SKU coordinates, independent of observed clicks.
    for i, (kind, _, _) in enumerate(KINDS):
        b, c, l = (7*i+3) % 10, (3*i+1) % 10, (2*i+1) % 5
        start = 1 + i + b*20 + c*200
        for suffix in (kind, PARAPHRASES[i]):
            yield Case(f"{BRANDS[b]} {COLORS[c]} {suffix} {LINES[l]}",
                       set(range(start + l*2000, N+1, 10000)))
        yield Case(f"{BRANDS[b]} {COLORS[c]} {kind}", set(range(start, N+1, 2000)))
    for unknown in ["xqzzl", "zzzz0001", "qyxwuv"]:
        yield Case(unknown, set())


def metrics(ids, truth, k=10):
    if not truth:
        raise ValueError("Use no-match controls separately")
    hits = [i for i, pid in enumerate(ids[:k], 1) if pid in truth]
    dcg = sum(1 / log2(i+1) for i in hits)
    ideal = sum(1 / log2(i+1) for i in range(1, min(len(truth), k)+1))
    return dcg/ideal, 1/hits[0] if hits else 0., len(hits)/len(truth)


def summarize(get_ids):
    results, controls, times, zero = [], [], [], 0
    for case in cases():
        start = time.perf_counter()
        ids = get_ids(case.query)
        times.append(1000*(time.perf_counter()-start))
        if case.relevant:
            results.append(metrics(ids, case.relevant))
            zero += int(not ids)
        else:
            controls.append(not ids)
    means = [round(sum(col)/len(results), 5) for col in zip(*results)]
    return dict(zip(("ndcg@10", "mrr@10", "recall@10"), means),
                positive_queries=len(results), zero_rate_positive=round(zero/len(results), 5),
                controls=len(controls), correctly_empty=sum(controls),
                zero_rate_all=round((zero+sum(controls))/len(times), 5),
                p95_ms=round(sorted(times)[int(.95*len(times))], 2))


def signals():
    counts = defaultdict(Counter)
    pairs = defaultdict(Counter)
    for event in traffic(N, 25000, 42, END, "eval"):
        for pid in event["products"]:
            counts[pid][event["kind"]] += 1
            pairs[pid, event["query"]][event["kind"]] += 1
            if event["kind"] == "click":
                counts[pid]["pop"] += 2**((event["event_time"]-END)/604800)
    return counts, pairs


def build_reference():
    docs, df, groups = {}, Counter(), defaultdict(list)
    counts, pairs = signals()
    for pid in range(1, N+1):
        row = normalize(product(pid))
        tf = Counter(document(row).split())
        df.update(tf.keys())
        groups[semantic_text(row["title"])].append(pid)
        docs[pid] = (tf, tf.total(), row["inventory"])
    avg = sum(d[1] for d in docs.values())/N
    vectors = [(concept(text), ids) for text, ids in groups.items()]

    def retrieve(query, hybrid):
        q = analyze(query)
        terms = list(dict.fromkeys(q.split()))
        lexical = {}
        for pid, (tf, length, _) in docs.items():
            s = sum(bm25(tf[t], df[t], N, length, avg) for t in terms if t in tf)
            if s:
                lexical[pid] = s
        top = sorted(lexical, key=lambda pid: (-lexical[pid], pid))[:100]
        if not hybrid:
            return top[:10]
        v = concept(q)
        semantic = {}
        for vec, ids in vectors:
            sim = sum(map(float.__mul__, v, vec))
            if sim >= .32:
                semantic.update(dict.fromkeys(ids, sim))
        candidates = set(top) | set(sorted(semantic, key=lambda p: (-semantic[p], p))[:100])
        rows = []
        for pid in candidates:
            c, pair = counts[pid], pairs[pid, q]
            rows.append(dict(product_id=pid, inventory=docs[pid][2],
                             bm25=lexical.get(pid, 0.), cosine=semantic.get(pid, 0.),
                             ctr=(c["click"]+1)/(c["search"]+10),
                             cvr=(c["purchase"]+1)/(c["click"]+20), popularity=c["pop"],
                             pair_ctr=(pair["click"]+1)/(pair["search"]+10)))
        return [r["product_id"] for r in rerank(rows, 10)]

    return retrieve


def reference():
    retrieve = build_reference()
    return {"bm25": summarize(lambda q: retrieve(q, False)),
            "hybrid_concept": summarize(lambda q: retrieve(q, True))}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", help="API root. Use a fresh 50k catalog.")
    args = parser.parse_args()
    if args.url:
        with urlopen(f"{args.url}/health", timeout=10) as response:
            status = json.load(response)
        if status["counts"]["gold/products"] != N:
            parser.error("HTTP evaluation requires the 50,000-product fixture")

        def http(q):
            params = urlencode(dict(q=q, k=10, track="false"))
            with urlopen(f"{args.url}/search?{params}", timeout=60) as response:
                return [x["product_id"] for x in json.load(response)["results"]]
        data = {"http_hybrid": summarize(http), "encoder": status["encoder"],
                "generation": status["generation"]}
    else:
        data = reference()
    print(json.dumps(dict(products=N, python=platform.python_version(),
                          platform=platform.system()+" "+platform.machine(), results=data), indent=2))


if __name__ == "__main__":
    main()
