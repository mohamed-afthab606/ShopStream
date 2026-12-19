from collections import Counter, defaultdict


def recommend(interactions, product_ids, limit=8):
    """Binary per-user co-occurrence, with popularity fallback for sparse users."""
    seen = defaultdict(set)
    for user, product in interactions:
        seen[user].add(product)
    popularity = Counter(p for items in seen.values() for p in items)
    pairs = Counter()
    for items in seen.values():
        for source in items:
            for target in items:
                if source != target:
                    pairs[source, target] += 1
    result = {}
    for user, items in seen.items():
        candidates = [p for p in product_ids if p not in items]
        ranked = sorted(
            candidates,
            key=lambda p: (-sum(pairs[i, p] for i in items), -popularity[p], p),
        )
        result[user] = ranked[:limit]
    return result
