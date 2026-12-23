"""Generate and persist document embeddings for the local knowledge index."""

import hashlib
import json
import os
import re
import tempfile
import time
from collections import deque
from pathlib import Path

import numpy as np
from google import genai
from google.genai import errors, types

from knowledge_retrieval import Chunk, build_chunks


EMBEDDING_MODEL = "gemini-embedding-2"
EMBEDDING_DIMENSION = 768
BATCH_SIZE = 30

# Conservative local budget; the server remains authoritative about quota.
MAX_EMBEDDINGS_PER_MINUTE = 60
RATE_LIMIT_WINDOW_SECONDS = 65.0
MAX_RETRIES = 5  # Additional attempts after the initial request.
RETRY_BUFFER_SECONDS = 5.0

PROJECT_ROOT = Path(__file__).resolve().parent.parent
INDEX_DIR = PROJECT_ROOT / "knowledge_index"
EMBEDDINGS_PATH = INDEX_DIR / "embeddings.npz"
METADATA_PATH = INDEX_DIR / "metadata.json"
CHECKPOINT_PATH = INDEX_DIR / "embedding_checkpoint.npz"


class RollingRateLimiter:
    """Track recent attempted inputs instead of resetting a fixed window."""

    def __init__(self, budget=MAX_EMBEDDINGS_PER_MINUTE,
                 window_seconds=RATE_LIMIT_WINDOW_SECONDS):
        if budget <= 0 or window_seconds <= 0:
            raise ValueError("Rate limiter settings must be positive.")
        self.budget = budget
        self.window_seconds = window_seconds
        self.events = deque()

    def acquire(self, count: int) -> None:
        if not 0 < count <= self.budget:
            raise ValueError("Request size must fit within the rate limit budget.")
        while True:
            now = time.monotonic()
            while self.events and now - self.events[0][0] >= self.window_seconds:
                self.events.popleft()
            used = sum(size for _, size in self.events)
            if used + count <= self.budget:
                # Count attempts, including requests that later receive a 429.
                self.events.append((now, count))
                return
            delay = max(0.05, self.events[0][0] + self.window_seconds - now)
            print(f"Local rate limit: waiting {delay:.1f}s...", flush=True)
            time.sleep(delay)


def _retry_delay(exc: Exception, retry_number: int) -> float:
    """Honor the server's retry hint when available; otherwise back off."""
    message = str(exc)
    delays = re.findall(r"retry\s+in\s+(\d+(?:\.\d+)?)\s*s", message, re.I)
    delays += re.findall(r"retryDelay['\"]?\s*:\s*['\"](\d+(?:\.\d+)?)s", message, re.I)
    if delays:
        return max(float(value) for value in delays) + RETRY_BUFFER_SECONDS
    return min(120.0, 30.0 * 2 ** (retry_number - 1)) + RETRY_BUFFER_SECONDS


def _embed_with_retry(contents, client: genai.Client, count: int,
                      limiter: RollingRateLimiter | None = None):
    """Retry transient quota errors without discarding successful batches."""
    for attempt in range(MAX_RETRIES + 1):
        if limiter is not None:
            limiter.acquire(count)
        try:
            return client.models.embed_content(
                model=EMBEDDING_MODEL,
                contents=contents,
                config=types.EmbedContentConfig(
                    output_dimensionality=EMBEDDING_DIMENSION,
                ),
            )
        except errors.APIError as exc:
            if getattr(exc, "code", None) != 429:
                raise
            # A daily quota cannot normally be resolved by short sleeps.
            message = str(exc).lower()
            if any(term in message for term in ("per day", "perday", "daily limit", "daily quota")):
                raise
            if attempt == MAX_RETRIES:
                print("Retry limit reached; any completed batches remain saved.", flush=True)
                raise
            delay = _retry_delay(exc, attempt + 1)
            print(f"Gemini 429: retry {attempt + 1}/{MAX_RETRIES} in {delay:.1f}s...", flush=True)
            time.sleep(delay)


def prepare_document_text(chunk: Chunk) -> str:
    """Preserve the project's existing asymmetric document format."""
    return f"title: {chunk.title or 'none'} | text: {chunk.text}"


def _extract_vectors(result, expected_count: int) -> list[list[float]]:
    embeddings = result.embeddings or []
    if len(embeddings) != expected_count:
        raise RuntimeError(f"Expected {expected_count} embeddings, received {len(embeddings)}.")
    vectors = []
    for embedding in embeddings:
        values = embedding.values
        if values is None or len(values) != EMBEDDING_DIMENSION:
            raise RuntimeError("Gemini returned an invalid embedding dimension.")
        vector = np.asarray(values, dtype=np.float32)
        if not np.isfinite(vector).all() or not np.any(vector):
            raise RuntimeError("Gemini returned a non-finite or zero embedding.")
        vectors.append(list(values))
    return vectors


def embed_document(chunk: Chunk, client: genai.Client) -> list[float]:
    result = _embed_with_retry(prepare_document_text(chunk), client, count=1)
    return _extract_vectors(result, 1)[0]


def embed_document_batch(chunks: list[Chunk], client: genai.Client,
                         limiter: RollingRateLimiter | None = None) -> list[list[float]]:
    """Each Content object represents one independently embedded chunk."""
    if not chunks:
        return []
    contents = [types.Content(parts=[types.Part.from_text(text=prepare_document_text(chunk))])
                for chunk in chunks]
    result = _embed_with_retry(contents, client, count=len(chunks), limiter=limiter)
    return _extract_vectors(result, len(chunks))


def _checkpoint_signature(chunks: list[Chunk]) -> str:
    """Resume only if model, dimensions, inputs and row order still match."""
    payload = {
        "model": EMBEDDING_MODEL,
        "dimension": EMBEDDING_DIMENSION,
        "inputs": [prepare_document_text(chunk) for chunk in chunks],
    }
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False).encode("utf-8")).hexdigest()


def _atomic_write(path: Path, writer) -> None:
    """Replace a file only after its new content is written successfully."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
            temporary = Path(handle.name)
            writer(handle)
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _load_checkpoint(path: Path, signature: str, total: int) -> np.ndarray:
    empty = np.empty((0, EMBEDDING_DIMENSION), dtype=np.float32)
    if not path.exists():
        return empty
    try:
        with np.load(path, allow_pickle=False) as saved:
            if saved["signature"].item() != signature:
                print("Checkpoint belongs to different inputs; starting a new build.")
                return empty
            matrix = np.asarray(saved["embeddings"], dtype=np.float32)
            if (matrix.ndim != 2 or matrix.shape[1] != EMBEDDING_DIMENSION
                    or matrix.shape[0] > total or not np.isfinite(matrix).all()
                    or np.any(~np.any(matrix, axis=1))):
                raise ValueError("Invalid checkpoint matrix.")
    except (OSError, ValueError, KeyError, EOFError) as exc:
        raise RuntimeError(f"Cannot read checkpoint {path}; inspect or remove it before retrying.") from exc
    print(f"Resuming from checkpoint: {len(matrix)}/{total} chunks.")
    return matrix


def _save_checkpoint(path: Path, signature: str, matrix: np.ndarray) -> None:
    _atomic_write(path, lambda handle: np.savez_compressed(
        handle, signature=np.asarray(signature), embeddings=matrix))


def embed_all_chunks(chunks: list[Chunk], client: genai.Client,
                     batch_size: int = BATCH_SIZE,
                     checkpoint_path: Path | None = None) -> np.ndarray:
    """Generate embeddings in batches and optionally checkpoint each batch."""
    if not 0 < batch_size <= MAX_EMBEDDINGS_PER_MINUTE:
        raise ValueError("batch_size must be positive and within the local budget.")
    if not chunks:
        raise ValueError("Cannot build an index from an empty knowledge base.")
    signature = _checkpoint_signature(chunks)
    total = len(chunks)
    matrix = (np.empty((0, EMBEDDING_DIMENSION), dtype=np.float32)
              if checkpoint_path is None else _load_checkpoint(checkpoint_path, signature, total))
    limiter = RollingRateLimiter()

    for start in range(len(matrix), total, batch_size):
        end = min(start + batch_size, total)
        print(f"Embedding chunks {start + 1}-{end} of {total}...", flush=True)
        vectors = embed_document_batch(chunks[start:end], client, limiter=limiter)
        matrix = np.concatenate((matrix, np.asarray(vectors, dtype=np.float32)), axis=0)
        if checkpoint_path is not None:
            _save_checkpoint(checkpoint_path, signature, matrix)
            print(f"Checkpoint saved: {len(matrix)}/{total} chunks.", flush=True)

    if matrix.shape != (total, EMBEDDING_DIMENSION):
        raise RuntimeError(f"Unexpected embedding matrix shape: {matrix.shape}.")
    return matrix


def build_metadata(chunks: list[Chunk]) -> dict:
    """Keep the existing metadata schema compatible with knowledge_search.py."""
    return {
        "embedding_model": EMBEDDING_MODEL,
        "embedding_dimension": EMBEDDING_DIMENSION,
        "chunk_count": len(chunks),
        "chunks": [
            {
                "row_index": row_index,
                "chunk_id": chunk.chunk_id,
                "parent_id": chunk.parent_id,
                "source": chunk.source,
                "document_type": chunk.document_type,
                "title": chunk.title,
                "h1": chunk.h1,
                "h2": chunk.h2,
                "h3": chunk.h3,
                "incident_name": chunk.incident_name,
                "chunk_index": chunk.chunk_index,
                "token_count": chunk.token_count,
                "text": chunk.text,
            }
            for row_index, chunk in enumerate(chunks)
        ],
    }


def save_index(embeddings: np.ndarray, metadata: dict) -> None:
    """Publish the complete index only after every chunk has an embedding."""
    if embeddings.shape != (metadata["chunk_count"], EMBEDDING_DIMENSION):
        raise ValueError("Embedding matrix and metadata are not aligned.")
    _atomic_write(EMBEDDINGS_PATH, lambda handle: np.savez_compressed(handle, embeddings=embeddings))
    encoded = json.dumps(metadata, indent=2, ensure_ascii=False).encode("utf-8")
    _atomic_write(METADATA_PATH, lambda handle: handle.write(encoded))


def build_embedding_index(client: genai.Client, batch_size: int = BATCH_SIZE) -> None:
    print("=" * 70)
    print("BUILDING KNOWLEDGE EMBEDDING INDEX")
    print("=" * 70)
    chunks = build_chunks()
    print(f"Loaded {len(chunks)} chunks.")
    embeddings = embed_all_chunks(chunks, client, batch_size=batch_size,
                                  checkpoint_path=CHECKPOINT_PATH)
    print("\nEmbedding matrix shape:", embeddings.shape)
    save_index(embeddings, build_metadata(chunks))
    # Keep the checkpoint until both final files are successfully written.
    CHECKPOINT_PATH.unlink(missing_ok=True)
    print(f"\nSaved embeddings to:\n{EMBEDDINGS_PATH}")
    print(f"\nSaved metadata to:\n{METADATA_PATH}")


def prepare_query_text(query: str) -> str:
    query = query.strip()
    if not query:
        raise ValueError("Query must not be empty.")
    return f"task: search result | query: {query}"


def embed_query(query: str, client: genai.Client) -> np.ndarray:
    result = _embed_with_retry(prepare_query_text(query), client, count=1)
    return np.asarray(_extract_vectors(result, 1)[0], dtype=np.float32)


if __name__ == "__main__":
    build_embedding_index(genai.Client())
