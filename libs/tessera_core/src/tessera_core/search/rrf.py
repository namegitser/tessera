"""Reciprocal rank fusion (P11 deep dive §5): merge ranked lists by rank, never by raw score.

BM25 scores are unbounded and cosine similarities are not, so adding them needs fragile
normalisation. RRF(d) = sum over lists of 1 / (k + rank(d)), k = 60: a document found by both
retrievers outranks one found by a single retriever, and k flattens the top (rank 1 vs 2 differ
by 1.6%, not 2x). Ties break on the id, so the order is deterministic.
"""


def rrf(*ranked_lists: list[str], k: int = 60, top: int = 10) -> list[tuple[str, float]]:
    scores: dict[str, float] = {}
    for ranked in ranked_lists:
        for rank, doc_id in enumerate(ranked, start=1):
            scores[doc_id] = scores.get(doc_id, 0.0) + 1.0 / (k + rank)
    return sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))[:top]
