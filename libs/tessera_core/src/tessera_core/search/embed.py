"""Embeddings: one pinned model for passages and queries (P11 deep dive §5).

Offline mode runs BAAI/bge-small-en-v1.5 locally (ONNX via fastembed; 384 dimensions, unit
length, so inner product = cosine). The LiteLLM alias `tessera-embed` replaces it when an API
key is configured; the model name is stored per row, so a model change means a re-embed.
"""

from typing import Any, Protocol

MODEL = "BAAI/bge-small-en-v1.5"
DIM = 384


class Embedder(Protocol):
    name: str

    def passages(self, texts: list[str]) -> list[list[float]]: ...
    def query(self, text: str) -> list[float]: ...


class FastEmbedder:  # pragma: no cover (downloads the model once; exercised live)
    name = MODEL

    def __init__(self) -> None:
        from fastembed import TextEmbedding

        self.model: Any = TextEmbedding(MODEL)

    def passages(self, texts: list[str]) -> list[list[float]]:
        return [v.tolist() for v in self.model.passage_embed(texts)]

    def query(self, text: str) -> list[float]:
        return [float(x) for x in next(iter(self.model.query_embed([text])))]
