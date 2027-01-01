"""Reviewed incident memory, separate from static RAG and runtime evidence.

Only explicit human review writes a record. Inference reads bounded, same-dataset
matches; no raw logs, credentials, rows or tool instructions are copied into memory.
"""
from __future__ import annotations

import json
import re
import uuid
from contextlib import closing
from datetime import datetime, timezone

from .task_tracker import assess_goal

STOP = set("the a an and or to of in at for from with is are was were be been not has have had error exception task run dag failed failure pipeline data validation validate csv row value values invalid detected field column type file input output expected found id orders payments".split())


class MemoryConflict(ValueError):
    pass


def now():
    return datetime.now(timezone.utc).isoformat()


def tokens(value):
    words = re.findall(r"[a-zA-Z][a-zA-Z0-9_]{1,70}", str(value).lower())
    return {part for word in words for part in [word, *word.split("_")]
            if len(part) >= 2 and part not in STOP and not part.isdigit()}


def checked_diagnosis(state):
    """Revalidate committed terminal diagnosis; older sessions may qualify too."""
    from agent_reliability import Diagnosis, Trace, validate_provenance
    from .task_tracker import verify_diagnosis_goal

    if state.status != "completed" or state.phase != "done" or not state.diagnosis:
        raise MemoryConflict("A completed, evidence-supported failed-run diagnosis is required.")
    try:
        diagnosis = Diagnosis.model_validate(state.diagnosis)
        if diagnosis.status != "diagnosed":
            raise ValueError("not a failed-run diagnosis")
        _, goal = assess_goal(state.observations, state.run_id)
        verify_diagnosis_goal(diagnosis, goal)
        validate_provenance(diagnosis, Trace(observations=state.observations, live=False))
    except (ValueError, KeyError, TypeError) as exc:
        raise MemoryConflict("Diagnosis does not meet the run-specific evidence gate.") from exc
    return diagnosis, goal


def symptom_tokens(state):
    """Use only exact-run, directly failed task log observations for retrieval."""
    _, goal = assess_goal(state.observations, state.run_id)
    if not goal.get("ready") or goal.get("expected_status") != "diagnosed":
        return set()
    required = {eid for group in goal["required_evidence_groups"] for eid in group}
    result = set()
    for o in state.observations:
        if o.get("evidence_id") not in required or o.get("tool_name") != "tool_get_task_logs":
            continue
        r = o.get("result") or {}
        for e in (r.get("errors") or [])[:5]:
            if isinstance(e, dict):
                result |= tokens(str(e.get("type", "")) + " " + str(e.get("message", ""))[:1000])
        for e in (r.get("events") or [])[:50]:
            if isinstance(e, dict) and str(e.get("level", "")).lower() in {"error", "critical", "fatal"}:
                result |= tokens(str(e.get("event", ""))[:1000])
    return result


class IncidentMemory:
    def __init__(self, store):
        self.store = store
        with closing(store._connect()) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS incident_memory (
                    memory_id TEXT PRIMARY KEY, source_session_id TEXT NOT NULL REFERENCES sessions(session_id),
                    dataset TEXT NOT NULL, run_id TEXT NOT NULL, title TEXT NOT NULL,
                    symptoms TEXT NOT NULL, root_cause TEXT NOT NULL, lesson TEXT NOT NULL,
                    evidence_ids TEXT NOT NULL, created_at TEXT NOT NULL, archived_at TEXT,
                    UNIQUE(dataset, run_id)
                );
                CREATE INDEX IF NOT EXISTS memory_dataset ON incident_memory(dataset, archived_at);
            """)

    @staticmethod
    def _record(row):
        item = dict(row)
        item["evidence_ids"] = json.loads(item["evidence_ids"])
        return item

    def list(self, dataset=None, *, include_archived=False):
        with closing(self.store._connect()) as db:
            import sqlite3
            db.row_factory = sqlite3.Row
            where = ["1=1"]
            params = []
            if dataset is not None:
                where.append("dataset=?")
                params.append(dataset)
            if not include_archived:
                where.append("archived_at IS NULL")
            rows = db.execute("SELECT * FROM incident_memory WHERE " + " AND ".join(where)
                              + " ORDER BY created_at DESC LIMIT 500", params).fetchall()
        return [self._record(r) for r in rows]

    def create(self, state, *, title, symptoms, root_cause, lesson, reviewed):
        if reviewed is not True:
            raise MemoryConflict("Explicit human review is required.")
        diagnosis, _ = checked_diagnosis(state)
        fields = [title, symptoms, root_cause, lesson]
        limits = [100, 400, 400, 600]
        if any(not isinstance(v, str) or not v.strip() or len(v.strip()) > n for v, n in zip(fields, limits)):
            raise MemoryConflict("Complete all reviewed fields within their length limits.")
        if len(tokens(symptoms)) < 2:
            raise MemoryConflict("Provide at least two specific symptom terms (for example duplicate order_id).")
        import sqlite3
        memory_id = uuid.uuid4().hex
        try:
            with closing(self.store._connect()) as db, db:
                db.execute("INSERT INTO incident_memory VALUES (?,?,?,?,?,?,?,?,?,?,NULL)",
                           (memory_id, state.session_id, state.dataset, state.run_id,
                            *(v.strip() for v in fields),
                            json.dumps([e.evidence_id for e in diagnosis.runtime_evidence]), now()))
        except sqlite3.IntegrityError as exc:
            raise MemoryConflict("A memory already exists for this dataset and DAG run (including archived records).") from exc
        return self.get(memory_id)

    def get(self, memory_id):
        import sqlite3
        with closing(self.store._connect()) as db:
            db.row_factory = sqlite3.Row
            row = db.execute("SELECT * FROM incident_memory WHERE memory_id=?", (memory_id,)).fetchone()
        if row is None:
            raise KeyError("Memory not found.")
        return self._record(row)

    def archive(self, memory_id):
        with closing(self.store._connect()) as db, db:
            db.execute("UPDATE incident_memory SET archived_at=COALESCE(archived_at, ?) WHERE memory_id=?", (now(), memory_id))
        return self.get(memory_id)

    def retrieve(self, state):
        query = symptom_tokens(state)
        if not query:
            return []
        hits = []
        for record in self.list(state.dataset):
            if record["run_id"] == state.run_id:
                continue
            terms = tokens(record["symptoms"])
            overlap = query & terms
            # At least two non-generic terms; do not retrieve just because the
            # dataset or failed task matches. Score is lexical coverage, not confidence.
            if len(overlap) < 2:
                continue
            score = round(len(overlap) / max(len(terms), 1), 3)
            hits.append({k: record[k] for k in ("memory_id", "source_session_id", "run_id",
                "title", "symptoms", "root_cause", "lesson")} | {
                "score": score, "matched_terms": sorted(overlap)[:10],
                "source": "human_reviewed_historical_note"})
        hits.sort(key=lambda r: (r["score"], len(r["matched_terms"]), r["memory_id"]), reverse=True)
        return hits[:3]
