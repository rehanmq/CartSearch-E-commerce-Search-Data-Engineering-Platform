"""Run one or more searches locally with just Python 3.12+."""
import argparse
from .domain import analyze, normalize
from .evaluate import build_reference
from .generate import product


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("queries", nargs="+", help="Quote each search phrase")
    args = parser.parse_args()
    retrieve = build_reference()
    for query in args.queries:
        normalized = analyze(query)
        if not normalized:
            continue
        print(f"\n{query!r} → {normalized!r}")
        for hybrid in (False, True):
            print("Hybrid (concept vectors)" if hybrid else "BM25")
            hits = retrieve(query, hybrid)
            if not hits:
                print("  No matches")
            for pid in hits[:3]:
                item = normalize(product(pid))
                print(f'  {pid:5d}   {item["title"]:<48} ${item["price_usd"]:>7}  '
                      f'{item["inventory"]:>3} in stock')


if __name__ == "__main__":
    main()
