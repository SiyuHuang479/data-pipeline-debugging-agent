import json
from pathlib import Path

import numpy as np

from google import genai
from google.genai import types

from knowledge_retrieval import Chunk, build_chunks

import time



EMBEDDING_MODEL = "gemini-embedding-2"
EMBEDDING_DIMENSION = 768

BATCH_SIZE = 30
MAX_EMBEDDINGS_PER_MINUTE = 90

PROJECT_ROOT = Path(__file__).resolve().parent.parent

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


def prepare_document_text(chunk: Chunk) -> str:
    """
    Format a knowledge chunk for asymmetric document retrieval.

    Gemini Embedding 2 recommends:
        title: {title} | text: {content}
    """
    title = chunk.title or "none"

    return (
        f"title: {title} | "
        f"text: {chunk.text}"
    )


def embed_document(
    chunk: Chunk,
    client: genai.Client,
) -> list[float]:
    """
    Generate an embedding vector for one knowledge chunk.
    """
    text = prepare_document_text(chunk)

    result = client.models.embed_content(
        model=EMBEDDING_MODEL,
        contents=text,
        config=types.EmbedContentConfig(
            output_dimensionality=EMBEDDING_DIMENSION,
        ),
    )

    if not result.embeddings:
        raise RuntimeError(
            "Gemini returned no embeddings."
        )

    embedding = result.embeddings[0].values

    if embedding is None:
        raise RuntimeError(
            "Gemini returned an embedding with no values."
        )

    if len(embedding) != EMBEDDING_DIMENSION:
        raise RuntimeError(
            "Unexpected embedding dimension: "
            f"expected {EMBEDDING_DIMENSION}, "
            f"received {len(embedding)}"
        )

    return embedding 



def embed_document_batch(
    chunks: list[Chunk],
    client: genai.Client,
) -> list[list[float]]:
    """
    Embed multiple knowledge chunks in one Gemini API request.
    """

    if not chunks:
        return []

def embed_document_batch(
    chunks: list[Chunk],
    client: genai.Client,
) -> list[list[float]]:
    """
    Embed multiple knowledge chunks in one request.

    Each chunk must be wrapped in its own Content object.
    Otherwise Gemini Embedding 2 aggregates multiple strings
    into one embedding.
    """

    if not chunks:
        return []

    contents = [
        types.Content(
            parts=[
                types.Part.from_text(
                    text=prepare_document_text(chunk)
                )
            ]
        )
        for chunk in chunks
    ]

    result = client.models.embed_content(
        model=EMBEDDING_MODEL,
        contents=contents,
        config=types.EmbedContentConfig(
            output_dimensionality=(
                EMBEDDING_DIMENSION
            ),
        ),
    )

    if not result.embeddings:
        raise RuntimeError(
            "Gemini returned no embeddings."
        )

    if len(result.embeddings) != len(chunks):
        raise RuntimeError(
            "Embedding count mismatch: "
            f"sent {len(chunks)} chunks, "
            f"received "
            f"{len(result.embeddings)} embeddings."
        )

    vectors = []

    for embedding in result.embeddings:

        values = embedding.values

        if values is None:
            raise RuntimeError(
                "Gemini returned an embedding "
                "with no values."
            )

        if len(values) != EMBEDDING_DIMENSION:
            raise RuntimeError(
                "Unexpected embedding dimension: "
                f"expected {EMBEDDING_DIMENSION}, "
                f"received {len(values)}."
            )

        vectors.append(
            list(values)
        )

    return vectors

    if not result.embeddings:
        raise RuntimeError(
            "Gemini returned no embeddings."
        )

    if len(result.embeddings) != len(chunks):
        raise RuntimeError(
            "Embedding count mismatch: "
            f"sent {len(chunks)} chunks, "
            f"received "
            f"{len(result.embeddings)} embeddings."
        )

    vectors = []

    for embedding in result.embeddings:

        values = embedding.values

        if values is None:
            raise RuntimeError(
                "Gemini returned an embedding "
                "with no values."
            )

        if len(values) != EMBEDDING_DIMENSION:
            raise RuntimeError(
                "Unexpected embedding dimension: "
                f"expected "
                f"{EMBEDDING_DIMENSION}, "
                f"received {len(values)}."
            )

        vectors.append(
            list(values)
        )

    return vectors


def embed_all_chunks(
    chunks: list[Chunk],
    client: genai.Client,
    batch_size: int = BATCH_SIZE,
) -> np.ndarray:

    if batch_size <= 0:
        raise ValueError(
            "batch_size must be greater than 0."
        )

    all_vectors = []

    total_chunks = len(chunks)

    window_start = time.monotonic()
    embeddings_in_window = 0

    for start in range(
        0,
        total_chunks,
        batch_size,
    ):

        end = min(
            start + batch_size,
            total_chunks,
        )

        batch = chunks[start:end]

        # ----------------------------------
        # Respect free-tier RPM limit
        # ----------------------------------

        if (
            embeddings_in_window
            + len(batch)
            > MAX_EMBEDDINGS_PER_MINUTE
        ):

            elapsed = (
                time.monotonic()
                - window_start
            )

            wait_seconds = max(
                0,
                60 - elapsed,
            )

            if wait_seconds > 0:

                print(
                    f"Rate limit window reached. "
                    f"Waiting "
                    f"{wait_seconds:.1f}s..."
                )

                time.sleep(
                    wait_seconds
                )

            window_start = (
                time.monotonic()
            )

            embeddings_in_window = 0

        print(
            f"Embedding chunks "
            f"{start + 1}-{end} "
            f"of {total_chunks}..."
        )

        vectors = embed_document_batch(
            batch,
            client,
        )

        all_vectors.extend(
            vectors
        )

        embeddings_in_window += len(
            batch
        )

    matrix = np.asarray(
        all_vectors,
        dtype=np.float32,
    )

    expected_shape = (
        total_chunks,
        EMBEDDING_DIMENSION,
    )

    if matrix.shape != expected_shape:
        raise RuntimeError(
            "Unexpected embedding matrix shape: "
            f"expected {expected_shape}, "
            f"received {matrix.shape}."
        )

    return matrix



def build_metadata(
    chunks: list[Chunk],
) -> dict:
    """
    Build JSON-serializable metadata aligned
    with rows in the embedding matrix.
    """

    chunk_metadata = []

    for row_index, chunk in enumerate(
        chunks
    ):

        chunk_metadata.append(
            {
                "row_index":
                    row_index,

                "chunk_id":
                    chunk.chunk_id,

                "parent_id":
                    chunk.parent_id,

                "source":
                    chunk.source,

                "document_type":
                    chunk.document_type,

                "title":
                    chunk.title,

                "h1":
                    chunk.h1,

                "h2":
                    chunk.h2,

                "h3":
                    chunk.h3,

                "incident_name":
                    chunk.incident_name,

                "chunk_index":
                    chunk.chunk_index,

                "token_count":
                    chunk.token_count,

                "text":
                    chunk.text,
            }
        )

    return {
        "embedding_model":
            EMBEDDING_MODEL,

        "embedding_dimension":
            EMBEDDING_DIMENSION,

        "chunk_count":
            len(chunks),

        "chunks":
            chunk_metadata,
    }


def save_index(
    embeddings: np.ndarray,
    metadata: dict,
) -> None:
    """
    Save vectors and metadata to disk.
    """

    INDEX_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    np.savez_compressed(
        EMBEDDINGS_PATH,
        embeddings=embeddings,
    )

    with open(
        METADATA_PATH,
        "w",
        encoding="utf-8",
    ) as file:

        json.dump(
            metadata,
            file,
            indent=2,
            ensure_ascii=False,
        )


def build_embedding_index(
    client: genai.Client,
    batch_size: int = BATCH_SIZE,
) -> None:
    """
    Build the complete local knowledge
    embedding index.
    """

    print("=" * 70)
    print("BUILDING KNOWLEDGE EMBEDDING INDEX")
    print("=" * 70)

    chunks = build_chunks()

    print(
        f"Loaded {len(chunks)} chunks."
    )

    embeddings = embed_all_chunks(
        chunks,
        client,
        batch_size=batch_size,
    )

    print(
        "\nEmbedding matrix shape:",
        embeddings.shape,
    )

    metadata = build_metadata(
        chunks
    )

    save_index(
        embeddings,
        metadata,
    )

    print(
        "\nSaved embeddings to:"
    )

    print(
        EMBEDDINGS_PATH
    )

    print(
        "\nSaved metadata to:"
    )

    print(
        METADATA_PATH
    )




def prepare_query_text(
    query: str,
) -> str:
    """
    Format a search query for asymmetric retrieval
    with Gemini Embedding 2.
    """

    query = query.strip()

    if not query:
        raise ValueError(
            "Query must not be empty."
        )

    return (
        f"task: search result | "
        f"query: {query}"
    )



def embed_query(
    query: str,
    client: genai.Client,
) -> np.ndarray:
    """
    Generate a 768-dimensional embedding
    for a search query.
    """

    text = prepare_query_text(
        query
    )

    result = client.models.embed_content(
        model=EMBEDDING_MODEL,
        contents=text,
        config=types.EmbedContentConfig(
            output_dimensionality=(
                EMBEDDING_DIMENSION
            ),
        ),
    )

    if not result.embeddings:
        raise RuntimeError(
            "Gemini returned no query embedding."
        )

    if len(result.embeddings) != 1:
        raise RuntimeError(
            "Expected exactly one query embedding, "
            f"received {len(result.embeddings)}."
        )

    values = result.embeddings[0].values

    if values is None:
        raise RuntimeError(
            "Gemini returned a query embedding "
            "with no values."
        )

    if len(values) != EMBEDDING_DIMENSION:
        raise RuntimeError(
            "Unexpected query embedding dimension: "
            f"expected {EMBEDDING_DIMENSION}, "
            f"received {len(values)}."
        )

    return np.asarray(
        values,
        dtype=np.float32,
    )





if __name__ == "__main__":

    client = genai.Client()

    build_embedding_index(
        client
    )