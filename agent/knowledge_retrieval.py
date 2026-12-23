from __future__ import annotations

import argparse
import hashlib
import math
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from statistics import mean
from typing import Callable, Optional

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_KNOWLEDGE_ROOT = PROJECT_ROOT / "knowledge"
DOCUMENT_TYPE_MAP = {
    "runbooks": "runbook",
    "concepts": "concept",
    "external": "external_reference",
    "incidents": "historical_incident",
}
HEADING_RE = re.compile(r"^(#{1,3})\s+(.+?)\s*$")
SENTENCE_RE = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9`*\[])")
INCIDENT_RE = re.compile(r"^incident\s*(?:\d+\b|[A-Z]+-?\d+\b|[:—–-])", re.I)
TokenCounter = Callable[[str], int]


@dataclass(frozen=True)
class ChunkingConfig:
    target_min_tokens: int = 300
    target_max_tokens: int = 600
    soft_max_tokens: int = 700
    hard_max_tokens: int = 900
    recursive_overlap_tokens: int = 64

    def validate(self) -> None:
        if not (0 < self.target_min_tokens <= self.target_max_tokens
                <= self.soft_max_tokens <= self.hard_max_tokens):
            raise ValueError("Expected 0 < target_min <= target_max <= soft_max <= hard_max")
        if self.recursive_overlap_tokens < 0:
            raise ValueError("recursive_overlap_tokens must be >= 0")


@dataclass
class Document:
    source: str
    document_type: str
    text: str


@dataclass
class MarkdownNode:
    level: int
    heading: Optional[str] = None
    body: list[str] = field(default_factory=list)
    children: list["MarkdownNode"] = field(default_factory=list)


@dataclass
class SemanticUnit:
    source: str
    document_type: str
    title: Optional[str]
    h1: Optional[str]
    h2: Optional[str]
    h3: Optional[str]
    incident_name: Optional[str]
    content: str


@dataclass
class Chunk:
    chunk_id: str
    parent_id: str
    text: str
    source: str
    document_type: str
    title: Optional[str]
    h1: Optional[str]
    h2: Optional[str]
    h3: Optional[str]
    incident_name: Optional[str]
    chunk_index: int
    token_count: int

    def to_dict(self) -> dict:
        return self.__dict__.copy()


def approximate_token_count(text: str) -> int:
    """Deterministic local estimate, not the embedding model's exact tokenizer."""
    text = text.strip()
    return 0 if not text else max(1, math.ceil(len(text) / 4))


# 1. Load documents

def _document_type(path: Path, knowledge_root: Path) -> str:
    relative = path.relative_to(knowledge_root)
    return DOCUMENT_TYPE_MAP.get(relative.parts[0], "unknown")


def load_documents(knowledge_root: Path = DEFAULT_KNOWLEDGE_ROOT) -> list[Document]:
    knowledge_root = Path(knowledge_root)
    if not knowledge_root.exists():
        raise FileNotFoundError(f"Knowledge directory not found: {knowledge_root}")
    documents = []
    for path in sorted(knowledge_root.rglob("*.md")):
        if not path.is_file():
            continue
        try:
            source = str(path.relative_to(PROJECT_ROOT))
        except ValueError:
            source = str(path)
        documents.append(Document(source, _document_type(path, knowledge_root),
                                  path.read_text(encoding="utf-8")))
    return documents


# 2. Parse Markdown into a tree, retaining every top-level heading.

def parse_markdown(text: str) -> MarkdownNode:
    """Parse H1-H3; fenced code and H4+ remain ordinary body text."""
    root = MarkdownNode(level=0)
    stack = [root]
    fence = None
    for line in text.splitlines():
        stripped = line.strip()
        marker = re.match(r"^(`{3,}|~{3,})(.*)$", stripped)
        if fence is not None:
            stack[-1].body.append(line)
            if (marker and marker.group(1)[0] == fence[0]
                    and len(marker.group(1)) >= len(fence)
                    and not marker.group(2).strip()):
                fence = None
            continue
        if marker:
            fence = marker.group(1)
            stack[-1].body.append(line)
            continue
        match = HEADING_RE.match(line)
        if not match:
            stack[-1].body.append(line)
            continue
        level = len(match.group(1))
        while stack[-1].level >= level:
            stack.pop()
        node = MarkdownNode(level=level, heading=match.group(2).strip())
        stack[-1].children.append(node)
        stack.append(node)
    return root


def _body(node: MarkdownNode) -> str:
    return "\n".join(node.body).strip()


def _primary_h1(root: MarkdownNode) -> Optional[MarkdownNode]:
    """The first H1 is the document title, NOT the traversal boundary."""
    return next((child for child in root.children if child.level == 1), None)


def _children(node: MarkdownNode, level: int) -> list[MarkdownNode]:
    return [child for child in node.children if child.level == level]


def _render_inside(node: MarkdownNode) -> str:
    """Render a subtree without repeating the node's own heading."""
    parts = []
    if _body(node):
        parts.append(_body(node))
    for child in node.children:
        parts.append(f"{'#' * child.level} {child.heading}")
        child_text = _render_inside(child)
        if child_text:
            parts.append(child_text)
    return "\n\n".join(parts).strip()


def _is_incident(node: MarkdownNode) -> bool:
    """Recognize explicit incident titles or structured incident records.

    Purpose, cross-incident patterns and retrieval guidance are ordinary
    knowledge sections, not historical incident records.
    """
    if node.level not in (1, 2) or not node.heading:
        return False
    labels = {(child.heading or "").casefold() for child in node.children}
    return bool(INCIDENT_RE.match(node.heading)) or {"symptoms", "root cause"} <= labels


# 3. Extract semantic units. One incident is one unit, regardless of H1/H2.

def extract_semantic_units(document: Document) -> list[SemanticUnit]:
    root = parse_markdown(document.text)
    first_h1 = _primary_h1(root)
    title = first_h1.heading if first_h1 else None
    units: list[SemanticUnit] = []

    def emit(path: dict[int, str], content: str,
             incident_name: Optional[str] = None) -> None:
        # Heading-only leaves are preserved too, so no source section vanishes.
        if content or path:
            units.append(SemanticUnit(
                source=document.source, document_type=document.document_type,
                title=title, h1=path.get(1), h2=path.get(2), h3=path.get(3),
                incident_name=incident_name, content=content,
            ))

    def visit(node: MarkdownNode, ancestors: dict[int, str]) -> None:
        path = dict(ancestors)
        if node.heading is not None:
            path[node.level] = node.heading

        if document.document_type == "historical_incident" and _is_incident(node):
            # Keep Symptoms / Root Cause / Evidence / Resolution / Lessons
            # together. Oversized records are split later, with this identity.
            emit(path, _render_inside(node), incident_name=node.heading)
            return

        body = _body(node)
        if body or (node.heading is not None and not node.children):
            emit(path, body)

        # Walk ALL children, not just descendants of the first H1.
        # Also supports documents with no H1 or skipped heading levels.
        for child in node.children:
            visit(child, path)

    visit(root, {})
    return units


# 4. Recursive fallback for oversized semantic units.

def _split_paragraphs(text: str) -> list[str]:
    """Preserve fenced code blocks as paragraphs when possible."""
    blocks, current = [], []
    fence = None

    def flush() -> None:
        nonlocal current
        value = "\n".join(current).strip()
        if value:
            blocks.append(value)
        current = []

    for line in text.splitlines():
        stripped = line.strip()
        marker = re.match(r"^(`{3,}|~{3,})(.*)$", stripped)
        if fence is not None:
            current.append(line)
            if (marker and marker.group(1)[0] == fence[0]
                    and len(marker.group(1)) >= len(fence)
                    and not marker.group(2).strip()):
                fence = None
        elif marker:
            fence = marker.group(1)
            current.append(line)
        elif not stripped:
            flush()
        else:
            current.append(line)
    flush()
    return blocks


def _split_sentences(text: str) -> list[str]:
    parts = [x.strip() for x in SENTENCE_RE.split(text.strip()) if x.strip()]
    if len(parts) > 1:
        return parts
    return [line.strip() for line in text.splitlines() if line.strip()] or [text.strip()]


def _split_words(text: str, max_tokens: int, token_counter: TokenCounter) -> list[str]:
    pieces, current = [], []
    for word in text.split():
        candidate = " ".join(current + [word])
        if current and token_counter(candidate) > max_tokens:
            pieces.append(" ".join(current))
            current = [word]
        else:
            current.append(word)
    if current:
        pieces.append(" ".join(current))
    return pieces


def _atomic_units(text: str, max_tokens: int, token_counter: TokenCounter) -> list[str]:
    atoms = []
    for paragraph in _split_paragraphs(text):
        if token_counter(paragraph) <= max_tokens:
            atoms.append(paragraph)
            continue
        for sentence in _split_sentences(paragraph):
            if token_counter(sentence) <= max_tokens:
                atoms.append(sentence)
            else:
                atoms.extend(_split_words(sentence, max_tokens, token_counter))
    return [atom for atom in atoms if atom]


def _pack(atoms: list[str], target_tokens: int, token_counter: TokenCounter) -> list[str]:
    groups, current = [], []
    for atom in atoms:
        candidate = "\n\n".join(current + [atom])
        if current and token_counter(candidate) > target_tokens:
            groups.append("\n\n".join(current).strip())
            current = [atom]
        else:
            current.append(atom)
    if current:
        groups.append("\n\n".join(current).strip())
    return groups


def _tail_within_budget(text: str, budget: int, token_counter: TokenCounter) -> str:
    if budget <= 0:
        return ""
    chosen = []
    for word in reversed(text.split()):
        candidate = " ".join(reversed(chosen + [word]))
        if token_counter(candidate) > budget:
            break
        chosen.append(word)
    return " ".join(reversed(chosen))


def _recursive_split(content: str, prefix: str, config: ChunkingConfig,
                     token_counter: TokenCounter) -> list[str]:
    """Paragraph -> sentence -> word fallback; overlap only within a unit."""
    prefix_tokens = token_counter(prefix + "\n\n")
    # Account for the separator that compose() inserts between prefix and body.
    prefix_tokens = max(prefix_tokens, token_counter(prefix)) + (1 if prefix else 0)
    payload_hard = config.hard_max_tokens - prefix_tokens
    if payload_hard <= 0:
        raise ValueError("Heading context exceeds available chunk budget")
    payload_target = min(payload_hard, max(1, config.target_max_tokens - prefix_tokens))
    atoms = _atomic_units(content, payload_target, token_counter)
    groups = _pack(atoms, payload_target, token_counter)
    if len(groups) <= 1:
        return groups or [content]
    result = [groups[0]]
    for i in range(1, len(groups)):
        current = groups[i]
        available_overlap = max(0, payload_hard - token_counter(current))
        overlap_budget = min(config.recursive_overlap_tokens, available_overlap)
        overlap = _tail_within_budget(groups[i - 1], overlap_budget, token_counter)
        combined = f"{overlap}\n\n{current}".strip() if overlap else current
        result.append(current if token_counter(combined) > payload_hard else combined)
    return result


# 5. Final chunks and metadata. Preserve the existing public interfaces.

def _heading_prefix(unit: SemanticUnit) -> str:
    headings = []
    for level, heading in enumerate((unit.h1, unit.h2, unit.h3), 1):
        if heading:
            headings.append(f"{'#' * level} {heading}")
    return "\n".join(headings)


def _hash(value: str) -> str:
    return hashlib.sha1(value.encode("utf-8")).hexdigest()[:16]


def _identity(unit: SemanticUnit) -> str:
    return "|".join([unit.source, unit.document_type, unit.h1 or "",
                     unit.h2 or "", unit.h3 or "", unit.incident_name or ""])


def chunk_semantic_unit(unit: SemanticUnit, config: ChunkingConfig,
                        token_counter: TokenCounter) -> list[Chunk]:
    prefix = _heading_prefix(unit)

    def compose(payload: str) -> str:
        if prefix and payload:
            return f"{prefix}\n\n{payload}".strip()
        return (prefix or payload).strip()

    whole = compose(unit.content)
    if token_counter(whole) <= config.soft_max_tokens:
        payloads = [unit.content]
    else:
        payloads = _recursive_split(unit.content, prefix, config, token_counter)
    parent_id = f"parent_{_hash(_identity(unit))}"
    chunks = []
    for index, payload in enumerate(payloads):
        text = compose(payload)
        count = token_counter(text)
        if count > config.hard_max_tokens:
            raise ValueError(f"Chunk exceeds hard maximum after recursive split: "
                             f"{unit.source} | {unit.h2} | {unit.h3} | {count} tokens")
        chunk_id = f"chunk_{_hash(_identity(unit) + '|' + str(index))}"
        chunks.append(Chunk(chunk_id=chunk_id, parent_id=parent_id, text=text,
                            source=unit.source, document_type=unit.document_type,
                            title=unit.title, h1=unit.h1, h2=unit.h2, h3=unit.h3,
                            incident_name=unit.incident_name, chunk_index=index,
                            token_count=count))
    return chunks


def chunk_documents(documents: list[Document], config: Optional[ChunkingConfig] = None,
                    token_counter: TokenCounter = approximate_token_count) -> list[Chunk]:
    config = config or ChunkingConfig()
    config.validate()
    chunks = []
    for document in documents:
        identities: Counter[str] = Counter()
        for unit in extract_semantic_units(document):
            identity = _identity(unit)
            occurrence = identities[identity]
            identities[identity] += 1
            new_chunks = chunk_semantic_unit(unit, config, token_counter)
            # Repeated headings at the same path must not create duplicate IDs.
            # Keep IDs for the first occurrence unchanged for compatibility.
            if occurrence:
                suffix = f"|occurrence={occurrence}"
                for chunk in new_chunks:
                    chunk.parent_id = f"parent_{_hash(identity + suffix)}"
                    chunk.chunk_id = f"chunk_{_hash(identity + suffix + '|' + str(chunk.chunk_index))}"
            chunks.extend(new_chunks)
    return chunks


def build_chunks(knowledge_root: Path = DEFAULT_KNOWLEDGE_ROOT,
                 config: Optional[ChunkingConfig] = None,
                 token_counter: TokenCounter = approximate_token_count) -> list[Chunk]:
    """Build and validate BEFORE embeddings are generated or saved."""
    config = config or ChunkingConfig()
    documents = load_documents(knowledge_root)
    if not documents:
        raise ValueError(f"No Markdown documents found: {knowledge_root}")
    chunks = chunk_documents(documents, config, token_counter)
    if not chunks:
        raise ValueError("Knowledge Base produced no chunks")
    validation = validate_chunks(documents, chunks, config)
    if validation["errors"]:
        raise ValueError("Knowledge chunk validation failed:\n" + "\n".join(validation["errors"]))
    for warning in validation["warnings"]:
        print(f"[CHUNK WARNING] {warning}")
    return chunks


# 6. Validation and inspection.

def chunk_statistics(chunks: list[Chunk]) -> dict:
    sizes = [chunk.token_count for chunk in chunks]
    return {"count": len(sizes), "average": round(mean(sizes), 1) if sizes else 0,
            "minimum": min(sizes, default=0), "maximum": max(sizes, default=0)}


def _source_coverage_error(document: Document, chunks: list[Chunk]) -> Optional[str]:
    """Check original source words in order, independently of unit extraction.

    Repeated heading prefixes, overlap, and whitespace normalization are allowed.
    This is a conservative coverage check, not a byte-for-byte reconstruction.
    Unlike counting documents, it detects a silently discarded top-level section.
    """
    original = document.text.split()
    indexed = (word for chunk in chunks for word in chunk.text.split())
    for i, word in enumerate(original):
        if not any(candidate == word for candidate in indexed):
            context = " ".join(original[max(0, i - 5):i + 12])
            return f"{document.source}: source coverage failed near {context!r}"
    return None


def _expected_incident_names(document: Document) -> list[str]:
    """Read incident identities from the Markdown tree, not the output chunks."""
    names = []

    def walk(node: MarkdownNode) -> None:
        if _is_incident(node):
            names.append(node.heading)
            return
        for child in node.children:
            walk(child)

    walk(parse_markdown(document.text))
    return names


def validate_chunks(documents: list[Document], chunks: list[Chunk],
                    config: Optional[ChunkingConfig] = None) -> dict:
    config = config or ChunkingConfig()
    errors, warnings = [], []
    by_source = defaultdict(list)
    known_sources = {document.source for document in documents}
    ids = set()
    for chunk in chunks:
        by_source[chunk.source].append(chunk)
        if not chunk.source or chunk.source not in known_sources:
            errors.append(f"{chunk.chunk_id}: missing or unknown source")
        if chunk.chunk_id in ids:
            errors.append(f"{chunk.chunk_id}: duplicate chunk ID")
        ids.add(chunk.chunk_id)
        if chunk.token_count > config.hard_max_tokens:
            errors.append(f"{chunk.chunk_id}: exceeds hard maximum "
                          f"({chunk.token_count} > {config.hard_max_tokens})")
        for heading in (chunk.h1, chunk.h2, chunk.h3):
            if heading and heading not in chunk.text:
                errors.append(f"{chunk.chunk_id}: heading not preserved: {heading}")
        if chunk.incident_name:
            if (chunk.document_type != "historical_incident"
                    or chunk.incident_name not in (chunk.h1, chunk.h2)
                    or chunk.incident_name not in chunk.text):
                errors.append(f"{chunk.chunk_id}: incident identity inconsistent")

    for document in documents:
        source_chunks = by_source[document.source]
        coverage_error = _source_coverage_error(document, source_chunks)
        if coverage_error:
            errors.append(coverage_error)
        if document.document_type == "historical_incident":
            expected = Counter(_expected_incident_names(document))
            actual_parents = defaultdict(set)
            for chunk in source_chunks:
                if chunk.incident_name:
                    actual_parents[chunk.incident_name].add(chunk.parent_id)
            actual = Counter({name: len(parents) for name, parents in actual_parents.items()})
            for name, count in (expected - actual).items():
                errors.append(f"{document.source}: missing incident record {name!r} ({count})")
            for name, count in (actual - expected).items():
                errors.append(f"{document.source}: unexpected incident identity {name!r} ({count})")

    coherence_checks = [
        ("failed vs upstream_failed", "external_reference", ("failed", "upstream_failed")),
        ("Runtime Evidence / Configuration / Knowledge Base", "concept",
         ("runtime evidence", "configuration", "knowledge base")),
    ]
    for label, doc_type, terms in coherence_checks:
        relevant = [chunk for chunk in chunks if chunk.document_type == doc_type]
        if relevant and not any(all(term.lower() in chunk.text.lower() for term in terms)
                                for chunk in relevant):
            warnings.append(f"{label!r} is not preserved inside one {doc_type} chunk")
    return {"errors": errors, "warnings": warnings}


def print_summary(documents: list[Document], chunks: list[Chunk], config: ChunkingConfig) -> None:
    stats = chunk_statistics(chunks)
    print("=" * 72)
    print("KNOWLEDGE CHUNKING SUMMARY")
    print("=" * 72)
    print(f"Documents:          {len(documents)}")
    print(f"Chunks:             {stats['count']}")
    print(f"Average tokens:     {stats['average']}")
    print(f"Minimum tokens:     {stats['minimum']}")
    print(f"Maximum tokens:     {stats['maximum']}")
    print(f"Above soft max:     {sum(c.token_count > config.soft_max_tokens for c in chunks)}")
    print(f"Above hard max:     {sum(c.token_count > config.hard_max_tokens for c in chunks)}")
    print("\nChunks by source:")
    by_source = Counter(c.source for c in chunks)
    for document in documents:
        print(f"  {by_source[document.source]:4d}  {document.source}")
    print("\nIndexed incident records:")
    incidents = sorted({c.incident_name for c in chunks if c.incident_name})
    for incident in incidents:
        print(f"  - {incident}")
    if not incidents:
        print("  (none)")


def print_chunk(chunk: Chunk, preview_chars: int = 600) -> None:
    hierarchy = " > ".join(x for x in (chunk.h1, chunk.h2, chunk.h3) if x)
    print("\n" + "-" * 72)
    print(f"Chunk ID:       {chunk.chunk_id}")
    print(f"Parent ID:      {chunk.parent_id}")
    print(f"Source:         {chunk.source}")
    print(f"Document type:  {chunk.document_type}")
    print(f"Hierarchy:      {hierarchy or '(none)'}")
    print(f"Incident:       {chunk.incident_name or '(none)'}")
    print(f"Subchunk index: {chunk.chunk_index}")
    print(f"Token count:    {chunk.token_count}")
    print("Text preview:")
    print(chunk.text[:preview_chars])
    if len(chunk.text) > preview_chars:
        print("...")


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect V2 structure-aware knowledge chunks.")
    parser.add_argument("--knowledge-root", type=Path, default=DEFAULT_KNOWLEDGE_ROOT)
    parser.add_argument("--show-all", action="store_true")
    parser.add_argument("--limit", type=int, default=8)
    parser.add_argument("--preview-chars", type=int, default=600)
    args = parser.parse_args()
    config = ChunkingConfig()
    documents = load_documents(args.knowledge_root)
    chunks = chunk_documents(documents, config)
    print_summary(documents, chunks, config)
    validation = validate_chunks(documents, chunks, config)
    if not documents or not chunks:
        validation["errors"].append("No indexable Markdown content found")
    print("\n" + "=" * 72)
    print("VALIDATION")
    print("=" * 72)
    for label in ("errors", "warnings"):
        print(f"{label.title()}: " + ("none" if not validation[label] else ""))
        for message in validation[label]:
            print(f"  - {message}")
    if validation["errors"]:
        raise SystemExit(1)
    shown = chunks if args.show_all else chunks[:max(args.limit, 0)]
    for chunk in shown:
        print_chunk(chunk, preview_chars=args.preview_chars)


if __name__ == "__main__":
    main()
