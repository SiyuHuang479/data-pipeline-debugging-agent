import json
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from google import genai

from embedding_tools import (
    embed_query,
    EMBEDDING_DIMENSION,
)


PROJECT_ROOT = (
    Path(__file__).resolve()
    .parent
    .parent
)

INDEX_DIR = (
    PROJECT_ROOT
    / "knowledge_index"
)

EMBEDDINGS_PATH = (
    INDEX_DIR
    / "embeddings.npz"
)

METADATA_PATH = (
    INDEX_DIR
    / "metadata.json"
)


@dataclass
class SearchResult:
    rank: int
    score: float

    row_index: int
    chunk_id: str
    source: str
    document_type: str

    title: str | None
    h1: str | None
    h2: str | None
    h3: str | None

    incident_name: str | None

    text: str





def load_index():
    """
    Load document embeddings and aligned chunk metadata.
    """

    if not EMBEDDINGS_PATH.exists():
        raise FileNotFoundError(
            f"Embedding index not found: "
            f"{EMBEDDINGS_PATH}"
        )

    if not METADATA_PATH.exists():
        raise FileNotFoundError(
            f"Metadata not found: "
            f"{METADATA_PATH}"
        )

    vector_data = np.load(
        EMBEDDINGS_PATH
    )

    embeddings = vector_data[
        "embeddings"
    ]

    with open(
        METADATA_PATH,
        "r",
        encoding="utf-8",
    ) as file:

        metadata = json.load(
            file
        )

    chunks = metadata["chunks"]

    if embeddings.ndim != 2:
        raise RuntimeError(
            "Embedding matrix must be 2-dimensional."
        )

    if embeddings.shape[1] != EMBEDDING_DIMENSION:
        raise RuntimeError(
            "Embedding dimension mismatch: "
            f"expected {EMBEDDING_DIMENSION}, "
            f"received {embeddings.shape[1]}."
        )

    if embeddings.shape[0] != len(chunks):
        raise RuntimeError(
            "Vector / metadata count mismatch: "
            f"{embeddings.shape[0]} vectors vs "
            f"{len(chunks)} metadata entries."
        )

    return embeddings, chunks



def normalize_vector(
    vector: np.ndarray,
) -> np.ndarray:

    norm = np.linalg.norm(
        vector
    )

    if norm == 0:
        raise ValueError(
            "Cannot normalize a zero vector."
        )

    return (
        vector
        / norm
    )



def normalize_matrix(
    matrix: np.ndarray,
) -> np.ndarray:

    norms = np.linalg.norm(
        matrix,
        axis=1,
        keepdims=True,
    )

    if np.any(norms == 0):
        raise ValueError(
            "Embedding matrix contains "
            "one or more zero vectors."
        )

    return (
        matrix
        / norms
    )



def search_knowledge(
    query: str,
    client: genai.Client,
    top_k: int = 5,
) -> list[SearchResult]:
    """
    Retrieve the top-k knowledge chunks
    most similar to the query.
    """

    if top_k <= 0:
        raise ValueError(
            "top_k must be greater than 0."
        )

    embeddings, metadata = (
        load_index()
    )

    query_vector = embed_query(
        query,
        client,
    )

    normalized_embeddings = (
        normalize_matrix(
            embeddings
        )
    )

    normalized_query = (
        normalize_vector(
            query_vector
        )
    )

    scores = (
        normalized_embeddings
        @ normalized_query
    )

    top_k = min(
        top_k,
        len(scores),
    )

    top_indices = np.argsort(
        scores
    )[::-1][:top_k]

    results = []

    for rank, row_index in enumerate(
        top_indices,
        start=1,
    ):

        item = metadata[
            int(row_index)
        ]

        results.append(
            SearchResult(
                rank=rank,

                score=float(
                    scores[row_index]
                ),

                row_index=int(
                    row_index
                ),

                chunk_id=item[
                    "chunk_id"
                ],

                source=item[
                    "source"
                ],

                document_type=item[
                    "document_type"
                ],

                title=item.get(
                    "title"
                ),

                h1=item.get(
                    "h1"
                ),

                h2=item.get(
                    "h2"
                ),

                h3=item.get(
                    "h3"
                ),

                incident_name=item.get(
                    "incident_name"
                ),

                text=item[
                    "text"
                ],
            )
        )

    return results


if __name__ == "__main__":

    client = genai.Client()

    query = (
        "Why is my Airflow task "
        "upstream_failed?"
    )

    print("=" * 72)
    print("KNOWLEDGE RETRIEVAL TEST")
    print("=" * 72)

    print(
        "Query:",
        query,
    )

    results = search_knowledge(
        query,
        client,
        top_k=5,
    )

    for result in results:

        print(
            "\n"
            + "-" * 72
        )

        print(
            "Rank:",
            result.rank,
        )

        print(
            "Score:",
            round(
                result.score,
                4,
            ),
        )

        print(
            "Source:",
            result.source,
        )

        hierarchy = " > ".join(
            value
            for value in (
                result.h1,
                result.h2,
                result.h3,
            )
            if value
        )

        print(
            "Hierarchy:",
            hierarchy,
        )

        print(
            "Text:"
        )

        print(
            result.text[:500]
        )
