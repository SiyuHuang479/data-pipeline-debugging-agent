from __future__ import annotations

import argparse
import hashlib
import math
import re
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

TokenCounter = Callable[[str], int]


@dataclass(frozen=True)
class ChunkingConfig:
    target_min_tokens: int = 300
    target_max_tokens: int = 600
    soft_max_tokens: int = 700
    hard_max_tokens: int = 900
    recursive_overlap_tokens: int = 64

    def validate(self) -> None:
        if not (
            0 < self.target_min_tokens
            <= self.target_max_tokens
            <= self.soft_max_tokens
            <= self.hard_max_tokens
        ):
            raise ValueError(
                "Expected 0 < target_min <= target_max "
                "<= soft_max <= hard_max"
            )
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
    """
    Deterministic local estimate for English engineering Markdown.

    Later, if exact accounting matters, pass the embedding model's real
    tokenizer/count function into build_chunks().
    """
    text = text.strip()
    return 0 if not text else max(1, math.ceil(len(text) / 4))


# ---------------------------------------------------------------------
# 1. Load documents
# ---------------------------------------------------------------------


def _document_type(path: Path, knowledge_root: Path) -> str:
    relative = path.relative_to(knowledge_root)
    return DOCUMENT_TYPE_MAP.get(relative.parts[0], "unknown")


def load_documents(
    knowledge_root: Path = DEFAULT_KNOWLEDGE_ROOT,
) -> list[Document]:
    knowledge_root = Path(knowledge_root)

    if not knowledge_root.exists():
        raise FileNotFoundError(
            f"Knowledge directory not found: {knowledge_root}"
        )

    documents = []

    for path in sorted(knowledge_root.rglob("*.md")):
        if not path.is_file():
            continue

        try:
            source = str(path.relative_to(PROJECT_ROOT))
        except ValueError:
            source = str(path)

        documents.append(
            Document(
                source=source,
                document_type=_document_type(path, knowledge_root),
                text=path.read_text(encoding="utf-8"),
            )
        )

    return documents


# ---------------------------------------------------------------------
# 2. Parse H1 / H2 / H3 hierarchy
# ---------------------------------------------------------------------


def parse_markdown(text: str) -> MarkdownNode:
    """
    Parse H1-H3 into a tree.

    Headings inside fenced code blocks are not interpreted as headings.
    H4+ remains ordinary body text for this V2 implementation.
    """
    root = MarkdownNode(level=0)
    stack = [root]
    in_fence = False

    for line in text.splitlines():
        stripped = line.strip()

        if stripped.startswith("```") or stripped.startswith("~~~"):
            in_fence = not in_fence
            stack[-1].body.append(line)
            continue

        match = None if in_fence else HEADING_RE.match(line)

        if not match:
            stack[-1].body.append(line)
            continue

        level = len(match.group(1))
        heading = match.group(2).strip()

        while stack[-1].level >= level:
            stack.pop()

        node = MarkdownNode(level=level, heading=heading)
        stack[-1].children.append(node)
        stack.append(node)

    return root


def _body(node: MarkdownNode) -> str:
    return "\n".join(node.body).strip()


def _primary_h1(root: MarkdownNode) -> Optional[MarkdownNode]:
    return next(
        (child for child in root.children if child.level == 1),
        None,
    )


def _children(node: MarkdownNode, level: int) -> list[MarkdownNode]:
    return [
        child
        for child in node.children
        if child.level == level
    ]


def _render_inside(node: MarkdownNode) -> str:
    """
    Render node body plus descendants, but not the node's own heading.
    """
    parts = []

    own_body = _body(node)
    if own_body:
        parts.append(own_body)

    for child in node.children:
        parts.append(f"{'#' * child.level} {child.heading}")
        child_text = _render_inside(child)
        if child_text:
            parts.append(child_text)

    return "\n\n".join(parts).strip()


# ---------------------------------------------------------------------
# 3. Turn Markdown structure into semantic units
# ---------------------------------------------------------------------


def extract_semantic_units(document: Document) -> list[SemanticUnit]:
    """
    Normal docs:
      - H2 with no H3 => H2 is one unit.
      - H2 with H3s => each H3 is one unit; meaningful H2 preamble is kept.
      - We do not force unrelated H3s together just to reach 300 tokens.

    Historical incident docs:
      - Each H2 incident is one primary unit, keeping Symptoms / Root Cause /
        Evidence / Resolution / Lessons together when size allows.
    """
    root = parse_markdown(document.text)
    h1_node = _primary_h1(root)

    container = h1_node or root
    h1 = h1_node.heading if h1_node else None
    title = h1

    units = []

    intro = _body(container)
    if intro:
        units.append(
            SemanticUnit(
                source=document.source,
                document_type=document.document_type,
                title=title,
                h1=h1,
                h2=None,
                h3=None,
                incident_name=None,
                content=intro,
            )
        )

    h2_nodes = _children(container, 2)

    # Special semantic rule: one historical incident is the parent unit.
    if document.document_type == "historical_incident":
        if h2_nodes:
            for h2 in h2_nodes:
                content = _render_inside(h2)
                if content:
                    units.append(
                        SemanticUnit(
                            source=document.source,
                            document_type=document.document_type,
                            title=title,
                            h1=h1,
                            h2=h2.heading,
                            h3=None,
                            incident_name=h2.heading,
                            content=content,
                        )
                    )
        elif not units:
            content = _render_inside(container)
            if content:
                units.append(
                    SemanticUnit(
                        source=document.source,
                        document_type=document.document_type,
                        title=title,
                        h1=h1,
                        h2=None,
                        h3=None,
                        incident_name=title,
                        content=content,
                    )
                )

        return units

    for h2 in h2_nodes:
        h3_nodes = _children(h2, 3)
        h2_body = _body(h2)

        if not h3_nodes:
            content = _render_inside(h2)
            if content:
                units.append(
                    SemanticUnit(
                        source=document.source,
                        document_type=document.document_type,
                        title=title,
                        h1=h1,
                        h2=h2.heading,
                        h3=None,
                        incident_name=None,
                        content=content,
                    )
                )
            continue

        # Do not lose a meaningful H2 preamble.
        if h2_body:
            units.append(
                SemanticUnit(
                    source=document.source,
                    document_type=document.document_type,
                    title=title,
                    h1=h1,
                    h2=h2.heading,
                    h3=None,
                    incident_name=None,
                    content=h2_body,
                )
            )

        for h3 in h3_nodes:
            content = _render_inside(h3)
            if content:
                units.append(
                    SemanticUnit(
                        source=document.source,
                        document_type=document.document_type,
                        title=title,
                        h1=h1,
                        h2=h2.heading,
                        h3=h3.heading,
                        incident_name=None,
                        content=content,
                    )
                )

    if not h2_nodes and not units:
        content = _render_inside(container)
        if content:
            units.append(
                SemanticUnit(
                    source=document.source,
                    document_type=document.document_type,
                    title=title,
                    h1=h1,
                    h2=None,
                    h3=None,
                    incident_name=None,
                    content=content,
                )
            )

    return units


# ---------------------------------------------------------------------
# 4. Recursive fallback for oversized semantic units
# ---------------------------------------------------------------------


def _split_paragraphs(text: str) -> list[str]:
    """
    Paragraph-like blocks, preserving fenced code blocks.
    """
    blocks = []
    current = []
    in_fence = False

    def flush() -> None:
        nonlocal current
        value = "\n".join(current).strip()
        if value:
            blocks.append(value)
        current = []

    for line in text.splitlines():
        stripped = line.strip()

        if stripped.startswith("```") or stripped.startswith("~~~"):
            in_fence = not in_fence
            current.append(line)
        elif not in_fence and not stripped:
            flush()
        else:
            current.append(line)

    flush()
    return blocks


def _split_sentences(text: str) -> list[str]:
    parts = [
        x.strip()
        for x in SENTENCE_RE.split(text.strip())
        if x.strip()
    ]

    if len(parts) > 1:
        return parts

    # Useful fallback for Markdown lists / workflows.
    lines = [
        line.strip()
        for line in text.splitlines()
        if line.strip()
    ]
    return lines or [text.strip()]


def _split_words(
    text: str,
    max_tokens: int,
    token_counter: TokenCounter,
) -> list[str]:
    pieces = []
    current = []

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


def _atomic_units(
    text: str,
    max_tokens: int,
    token_counter: TokenCounter,
) -> list[str]:
    atoms = []

    for paragraph in _split_paragraphs(text):
        if token_counter(paragraph) <= max_tokens:
            atoms.append(paragraph)
            continue

        for sentence in _split_sentences(paragraph):
            if token_counter(sentence) <= max_tokens:
                atoms.append(sentence)
            else:
                atoms.extend(
                    _split_words(
                        sentence,
                        max_tokens=max_tokens,
                        token_counter=token_counter,
                    )
                )

    return [atom for atom in atoms if atom]


def _pack(
    atoms: list[str],
    target_tokens: int,
    token_counter: TokenCounter,
) -> list[str]:
    groups = []
    current = []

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


def _tail_within_budget(
    text: str,
    budget: int,
    token_counter: TokenCounter,
) -> str:
    if budget <= 0:
        return ""

    chosen = []

    for word in reversed(text.split()):
        candidate = " ".join(reversed(chosen + [word]))

        if token_counter(candidate) > budget:
            break

        chosen.append(word)

    return " ".join(reversed(chosen))


def _recursive_split(
    content: str,
    prefix: str,
    config: ChunkingConfig,
    token_counter: TokenCounter,
) -> list[str]:
    """
    paragraph groups -> sentences -> word fallback

    Overlap is added only here, never between normal Markdown sections.
    """
    prefix_tokens = token_counter(prefix)

    payload_target = max(
        50,
        config.target_max_tokens - prefix_tokens,
    )
    payload_hard = max(
        payload_target,
        config.hard_max_tokens - prefix_tokens,
    )

    atoms = _atomic_units(
        content,
        max_tokens=payload_target,
        token_counter=token_counter,
    )
    groups = _pack(
        atoms,
        target_tokens=payload_target,
        token_counter=token_counter,
    )

    if len(groups) <= 1:
        return groups or [content]

    result = [groups[0]]

    for i in range(1, len(groups)):
        current = groups[i]

        available_overlap = max(
            0,
            payload_hard - token_counter(current),
        )
        overlap_budget = min(
            config.recursive_overlap_tokens,
            available_overlap,
        )

        overlap = _tail_within_budget(
            groups[i - 1],
            budget=overlap_budget,
            token_counter=token_counter,
        )

        combined = (
            f"{overlap}\n\n{current}".strip()
            if overlap
            else current
        )

        result.append(
            current
            if token_counter(combined) > payload_hard
            else combined
        )

    return result


# ---------------------------------------------------------------------
# 5. Create final chunks + metadata
# ---------------------------------------------------------------------


def _heading_prefix(unit: SemanticUnit) -> str:
    headings = []

    if unit.h1:
        headings.append(f"# {unit.h1}")
    if unit.h2:
        headings.append(f"## {unit.h2}")
    if unit.h3:
        headings.append(f"### {unit.h3}")

    return "\n".join(headings)


def _hash(value: str) -> str:
    return hashlib.sha1(value.encode("utf-8")).hexdigest()[:16]


def _identity(unit: SemanticUnit) -> str:
    return "|".join(
        [
            unit.source,
            unit.document_type,
            unit.h1 or "",
            unit.h2 or "",
            unit.h3 or "",
            unit.incident_name or "",
        ]
    )


def chunk_semantic_unit(
    unit: SemanticUnit,
    config: ChunkingConfig,
    token_counter: TokenCounter,
) -> list[Chunk]:
    prefix = _heading_prefix(unit)

    def compose(payload: str) -> str:
        if prefix and payload:
            return f"{prefix}\n\n{payload}".strip()
        return (prefix or payload).strip()

    whole = compose(unit.content)

    if token_counter(whole) <= config.soft_max_tokens:
        payloads = [unit.content]
    else:
        payloads = _recursive_split(
            unit.content,
            prefix=prefix,
            config=config,
            token_counter=token_counter,
        )

    parent_id = f"parent_{_hash(_identity(unit))}"
    chunks = []

    for index, payload in enumerate(payloads):
        text = compose(payload)
        count = token_counter(text)

        if count > config.hard_max_tokens:
            raise ValueError(
                f"Chunk exceeds hard maximum after recursive split: "
                f"{unit.source} | {unit.h2} | {unit.h3} | "
                f"{count} tokens"
            )

        chunk_id = f"chunk_{_hash(_identity(unit) + '|' + str(index))}"

        chunks.append(
            Chunk(
                chunk_id=chunk_id,
                parent_id=parent_id,
                text=text,
                source=unit.source,
                document_type=unit.document_type,
                title=unit.title,
                h1=unit.h1,
                h2=unit.h2,
                h3=unit.h3,
                incident_name=unit.incident_name,
                chunk_index=index,
                token_count=count,
            )
        )

    return chunks


def chunk_documents(
    documents: list[Document],
    config: Optional[ChunkingConfig] = None,
    token_counter: TokenCounter = approximate_token_count,
) -> list[Chunk]:
    config = config or ChunkingConfig()
    config.validate()

    chunks = []

    for document in documents:
        for unit in extract_semantic_units(document):
            chunks.extend(
                chunk_semantic_unit(
                    unit,
                    config=config,
                    token_counter=token_counter,
                )
            )

    return chunks


def build_chunks(
    knowledge_root: Path = DEFAULT_KNOWLEDGE_ROOT,
    config: Optional[ChunkingConfig] = None,
    token_counter: TokenCounter = approximate_token_count,
) -> list[Chunk]:
    documents = load_documents(knowledge_root)
    return chunk_documents(
        documents,
        config=config,
        token_counter=token_counter,
    )


# ---------------------------------------------------------------------
# 6. Validation / inspection
# ---------------------------------------------------------------------


def chunk_statistics(chunks: list[Chunk]) -> dict:
    sizes = [chunk.token_count for chunk in chunks]

    if not sizes:
        return {
            "count": 0,
            "average": 0,
            "minimum": 0,
            "maximum": 0,
        }

    return {
        "count": len(chunks),
        "average": round(mean(sizes), 1),
        "minimum": min(sizes),
        "maximum": max(sizes),
    }


def validate_chunks(
    documents: list[Document],
    chunks: list[Chunk],
    config: Optional[ChunkingConfig] = None,
) -> dict:
    """
    Validate hard structural guarantees and warn when two project-critical
    comparison concepts appear in a source document but no single chunk keeps
    them together.
    """
    config = config or ChunkingConfig()
    errors = []
    warnings = []

    for chunk in chunks:
        if not chunk.source:
            errors.append(f"{chunk.chunk_id}: missing source")

        if chunk.token_count > config.hard_max_tokens:
            errors.append(
                f"{chunk.chunk_id}: exceeds hard maximum "
                f"({chunk.token_count} > {config.hard_max_tokens})"
            )

        if (
            chunk.document_type == "historical_incident"
            and not chunk.incident_name
        ):
            errors.append(
                f"{chunk.chunk_id}: historical incident lost incident identity"
            )

        for heading in (chunk.h1, chunk.h2, chunk.h3):
            if heading and heading not in chunk.text:
                errors.append(
                    f"{chunk.chunk_id}: heading not preserved: {heading}"
                )

    coherence_checks = [
        {
            "label": "failed vs upstream_failed",
            "document_type": "external_reference",
            "terms": (
                "failed",
                "upstream_failed",
            ),
        },
        {
            "label": "Runtime Evidence / Configuration / Knowledge Base",
            "document_type": "concept",
            "terms": (
                "runtime evidence",
                "configuration",
                "knowledge base",
            ),
        },
    ]


    for check in coherence_checks:

        relevant_chunks = [
            chunk
            for chunk in chunks
            if chunk.document_type
            == check["document_type"]
        ]

        if not relevant_chunks:
            continue

        preserved = any(
            all(
                term.lower()
                in chunk.text.lower()

                for term
                in check["terms"]
            )

            for chunk
            in relevant_chunks
        )

        if not preserved:

            warnings.append(
                f"{check['label']!r} "
                f"is not preserved inside "
                f"one {check['document_type']} chunk"
            )

    return {
        "errors": errors,
        "warnings": warnings,
    }


def print_summary(
    documents: list[Document],
    chunks: list[Chunk],
    config: ChunkingConfig,
) -> None:
    stats = chunk_statistics(chunks)

    print("=" * 72)
    print("KNOWLEDGE CHUNKING SUMMARY")
    print("=" * 72)
    print(f"Documents:          {len(documents)}")
    print(f"Chunks:             {stats['count']}")
    print(f"Average tokens:     {stats['average']}")
    print(f"Minimum tokens:     {stats['minimum']}")
    print(f"Maximum tokens:     {stats['maximum']}")
    print(
        "Above soft max:     "
        f"{sum(c.token_count > config.soft_max_tokens for c in chunks)}"
    )
    print(
        "Above hard max:     "
        f"{sum(c.token_count > config.hard_max_tokens for c in chunks)}"
    )


def print_chunk(chunk: Chunk, preview_chars: int = 600) -> None:
    hierarchy = " > ".join(
        x
        for x in (chunk.h1, chunk.h2, chunk.h3)
        if x
    )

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
    parser = argparse.ArgumentParser(
        description="Inspect V2 structure-aware knowledge chunks."
    )
    parser.add_argument(
        "--knowledge-root",
        type=Path,
        default=DEFAULT_KNOWLEDGE_ROOT,
    )
    parser.add_argument("--show-all", action="store_true")
    parser.add_argument("--limit", type=int, default=8)
    parser.add_argument("--preview-chars", type=int, default=600)
    args = parser.parse_args()

    config = ChunkingConfig()

    documents = load_documents(args.knowledge_root)
    chunks = chunk_documents(
        documents,
        config=config,
    )

    print_summary(
        documents,
        chunks,
        config,
    )

    validation = validate_chunks(
        documents,
        chunks,
        config=config,
    )

    print("\n" + "=" * 72)
    print("VALIDATION")
    print("=" * 72)
    print(
        "Errors: "
        + ("none" if not validation["errors"] else "")
    )
    for error in validation["errors"]:
        print(f"  - {error}")

    print(
        "Warnings: "
        + ("none" if not validation["warnings"] else "")
    )
    for warning in validation["warnings"]:
        print(f"  - {warning}")

    shown = (
        chunks
        if args.show_all
        else chunks[: max(args.limit, 0)]
    )

    for chunk in shown:
        print_chunk(
            chunk,
            preview_chars=args.preview_chars,
        )


if __name__ == "__main__":
    main()
