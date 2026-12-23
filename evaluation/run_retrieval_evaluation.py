"""Evaluate standalone knowledge retrieval using manually specified section labels.

Run from the repository root: python evaluation/run_retrieval_evaluation.py
No Docker or Airflow is needed. Each case makes a query embedding API call.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'agent'))
CASES_FILE = ROOT / 'evaluation' / 'retrieval_cases.json'
RESULTS_FILE = ROOT / 'evaluation' / 'retrieval_results.json'
TOP_K = 5
MATCH_FIELDS = {'source', 'h1', 'h2', 'h3', 'incident_name'}


def matches_label(item: dict, label: dict) -> bool:
    """Match exact metadata fields; null means that heading must be absent."""
    return all(item.get(key) == value for key, value in label.items())


def is_relevant(item: dict, labels: list[dict]) -> bool:
    # Labels are OR-ed; all fields within a label must match (AND).
    return any(matches_label(item, label) for label in labels)


def load_cases(path: Path) -> list[dict]:
    cases = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(cases, list) or not cases:
        raise ValueError('Expected a non-empty list of retrieval cases.')
    seen = set()
    for case in cases:
        for field in ('id', 'query', 'category', 'group'):
            if not isinstance(case.get(field), str) or not case[field].strip():
                raise ValueError(f'Missing {field}: {case!r}')
        if case['id'] in seen:
            raise ValueError(f'Duplicate case ID: {case["id"]}')
        seen.add(case['id'])
        labels = case.get('relevant_sections')
        if not isinstance(labels, list) or not labels:
            raise ValueError(f'No relevance labels: {case["id"]}')
        for label in labels:
            if (not isinstance(label, dict) or not label.get('source')
                    or not label.keys() <= MATCH_FIELDS
                    or not any(label.get(k) for k in MATCH_FIELDS - {'source'})):
                raise ValueError(f'Invalid or overly broad label: {label!r}')
    return cases


def validate_labels(cases: list[dict], metadata: list[dict]) -> None:
    """Fail before API calls if any manually labeled section is absent."""
    missing = []
    for case in cases:
        for label in case['relevant_sections']:
            if not any(matches_label(item, label) for item in metadata):
                missing.append(f'{case["id"]}: {label}')
    if missing:
        raise ValueError('Labels not found in the current index:\n' + '\n'.join(missing))


def score_ranking(relevance: list[bool]) -> dict:
    """Binary hit rates and reciprocal rank, truncated at five results."""
    relevance = relevance[:TOP_K]
    first = next((i for i, relevant in enumerate(relevance, 1) if relevant), None)
    return {
        'first_relevant_rank': first,
        'hit_at_1': int(first is not None and first <= 1),
        'hit_at_3': int(first is not None and first <= 3),
        'hit_at_5': int(first is not None and first <= 5),
        'rr_at_5': 1.0 / first if first is not None else 0.0,
        'precision_at_5': sum(relevance) / TOP_K,
    }


def summarize(rows: list[dict]) -> dict:
    """Report API errors separately; never silently count them as misses."""
    completed = [row for row in rows if row['status'] == 'OK']
    result = {
        'total_cases': len(rows),
        'evaluated_cases': len(completed),
        'errors': len(rows) - len(completed),
    }
    for metric in ('hit_at_1', 'hit_at_3', 'hit_at_5', 'rr_at_5', 'precision_at_5'):
        name = 'mrr_at_5' if metric == 'rr_at_5' else metric
        result[name] = mean(row['metrics'][metric] for row in completed) if completed else None
    return result


def result_to_dict(result: Any) -> dict:
    # Keep all information needed to inspect the ranking after the run.
    return {key: getattr(result, key, None) for key in (
        'rank', 'score', 'chunk_id', 'source', 'document_type',
        'h1', 'h2', 'h3', 'incident_name', 'text',
    )}


def evaluate_case(case: dict, client: Any, search: Any) -> dict:
    start = time.monotonic()
    row = {'id': case['id'], 'group': case['group'], 'category': case['category'],
           'query': case['query'], 'relevant_sections': case['relevant_sections']}
    try:
        results = search(query=case['query'], client=client, top_k=TOP_K)
        ranking = []
        for result in results:
            item = result_to_dict(result)
            item['relevant'] = is_relevant(item, case['relevant_sections'])
            ranking.append(item)
        row.update(status='OK', ranking=ranking,
                   metrics=score_ranking([item['relevant'] for item in ranking]))
    except Exception as exc:
        # Do not persist raw exception messages that might contain credentials.
        row.update(status='ERROR', error_type=type(exc).__name__,
                   error_code=getattr(exc, 'code', None))
    row['elapsed_seconds'] = round(time.monotonic() - start, 3)
    return row


def grouped_summary(rows: list[dict], field: str) -> dict:
    groups = defaultdict(list)
    for row in rows:
        groups[row[field]].append(row)
    return {key: summarize(group) for key, group in sorted(groups.items())}


def print_summary(label: str, stats: dict) -> None:
    print(f'\n{label}: {stats["evaluated_cases"]}/{stats["total_cases"]} evaluated '
          f'({stats["errors"]} errors)')
    for key in ('hit_at_1', 'hit_at_3', 'hit_at_5', 'mrr_at_5', 'precision_at_5'):
        value = stats[key]
        print(f'  {key:16s} {value:.4f}' if value is not None else f'  {key:16s} N/A')


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cases', type=Path, default=CASES_FILE)
    parser.add_argument('--output', type=Path, default=RESULTS_FILE)
    parser.add_argument('--group', choices=['all', 'smoke', 'new'], default='all')
    parser.add_argument('--validate-only', action='store_true', help='Check labels without Gemini API calls.')
    args = parser.parse_args()

    # Keep imports local so the pure evaluation helpers can be unit-tested offline.
    from knowledge_search import load_index, search_knowledge
    from embedding_tools import EMBEDDING_MODEL, EMBEDDING_DIMENSION

    cases = load_cases(args.cases)
    if args.group != 'all':
        cases = [case for case in cases if case['group'] == args.group]
    if not cases:
        raise ValueError('No cases selected.')
    embeddings, metadata = load_index()
    validate_labels(cases, metadata)
    print(f'Label validation: PASS ({len(cases)} cases; {len(metadata)} indexed chunks)')
    if args.validate_only:
        return

    from google import genai
    client = genai.Client()
    rows = []
    for i, case in enumerate(cases, 1):
        row = evaluate_case(case, client, search_knowledge)
        rows.append(row)
        if row['status'] == 'OK':
            rank = row['metrics']['first_relevant_rank']
            outcome = f'first relevant rank = {rank}' if rank else 'MISS@5'
        else:
            outcome = f'ERROR: {row["error_type"]} ({row["error_code"]})'
        print(f'[{i:02d}/{len(cases):02d}] {case["id"]}: {outcome}', flush=True)

    # Fingerprint the actual loaded vectors and metadata for reproducible comparisons.
    index_hash = hashlib.sha256(embeddings.tobytes())
    index_hash.update(json.dumps(metadata, sort_keys=True, ensure_ascii=False).encode('utf-8'))
    report = {
        'timestamp_utc': datetime.now(timezone.utc).isoformat(),
        'retrieval': 'cosine_similarity', 'top_k': TOP_K,
        'embedding_model': EMBEDDING_MODEL, 'embedding_dimension': EMBEDDING_DIMENSION,
        'index_chunk_count': len(metadata), 'index_sha256': index_hash.hexdigest(),
        'cases_sha256': hashlib.sha256(args.cases.read_bytes()).hexdigest(),
        'selected_group': args.group,
        'overall': summarize(rows),
        'by_group': grouped_summary(rows, 'group'),
        'by_category': grouped_summary(rows, 'category'),
        'results': rows,
    }
    print_summary('Overall', report['overall'])
    for group, stats in report['by_group'].items():
        print_summary(f'Group: {group}', stats)
    for category, stats in report['by_category'].items():
        print_summary(f'Category: {category}', stats)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(f'\nSaved: {args.output}')
    if report['overall']['errors']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
