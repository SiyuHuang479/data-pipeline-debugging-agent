"""SQLite snapshots + incremental event journal, with a per-session OS lock.

This is a local macOS/Linux demo implementation. SQLite commits state and
events together. The lock prevents two local processes resuming one session.
"""
from __future__ import annotations

import fcntl
import json
import os
import re
import sqlite3
from contextlib import contextmanager, closing
from datetime import datetime, timezone
from pathlib import Path

from .state import AgentState


class SessionConflict(RuntimeError):
    pass


class SessionStore:
    def __init__(self, path: str | Path):
        self.path = Path(path).expanduser().resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        # Create with private permissions before SQLite opens it.
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
        os.close(fd)
        os.chmod(self.path, 0o600)
        self.lock_dir = self.path.parent / (self.path.name + ".locks")
        self.lock_dir.mkdir(exist_ok=True, mode=0o700)
        with closing(self._connect()) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS sessions (
                    session_id TEXT PRIMARY KEY, revision INTEGER NOT NULL,
                    status TEXT NOT NULL, updated_at TEXT NOT NULL,
                    event_count INTEGER NOT NULL, snapshot TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS checkpoints (
                    session_id TEXT NOT NULL REFERENCES sessions(session_id),
                    revision INTEGER NOT NULL, saved_at TEXT NOT NULL,
                    phase TEXT NOT NULL, snapshot TEXT NOT NULL,
                    PRIMARY KEY(session_id, revision)
                );
                CREATE TABLE IF NOT EXISTS events (
                    session_id TEXT NOT NULL REFERENCES sessions(session_id),
                    seq INTEGER NOT NULL, event TEXT NOT NULL,
                    PRIMARY KEY(session_id, seq)
                );
            """)

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute("PRAGMA foreign_keys=ON")
        return db

    @staticmethod
    def _validate_id(session_id: str):
        if not re.fullmatch(r"[a-f0-9]{32}", session_id):
            raise ValueError("Invalid session ID.")

    @contextmanager
    def lock(self, session_id: str):
        self._validate_id(session_id)
        fd = os.open(self.lock_dir / (session_id + ".lock"), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise SessionConflict("Session is already running in another local process.") from exc
            yield
        finally:
            os.close(fd)  # OS releases lock, including after process death.

    def save(self, state: AgentState):
        """CAS revision + append-only events + snapshot in one transaction."""
        now = datetime.now(timezone.utc).isoformat()
        rev = state.revision + 1
        snapshot = state.model_copy(update={"revision": rev}).model_dump_json()
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT revision, event_count FROM sessions WHERE session_id=?",
                             (state.session_id,)).fetchone()
            if row is None:
                if state.revision != 0:
                    raise SessionConflict("Session disappeared.")
                previous_count = 0
                db.execute("INSERT INTO sessions VALUES (?, ?, ?, ?, ?, ?)",
                           (state.session_id, rev, state.status, now, len(state.events), snapshot))
            else:
                if row[0] != state.revision or row[1] > len(state.events):
                    raise SessionConflict("Stale checkpoint or shortened event journal.")
                previous_count = row[1]
                db.execute("UPDATE sessions SET revision=?,status=?,updated_at=?,event_count=?,snapshot=? WHERE session_id=?",
                           (rev, state.status, now, len(state.events), snapshot, state.session_id))
            db.execute("INSERT INTO checkpoints VALUES (?, ?, ?, ?, ?)",
                       (state.session_id, rev, now, state.phase, snapshot))
            db.executemany("INSERT INTO events VALUES (?, ?, ?)",
                           [(state.session_id, i+1, json.dumps(event, ensure_ascii=False))
                            for i, event in enumerate(state.events[previous_count:], previous_count)])
        state.revision = rev

    def load(self, session_id: str) -> AgentState:
        self._validate_id(session_id)
        with closing(self._connect()) as db:
            row = db.execute("SELECT snapshot FROM sessions WHERE session_id=?", (session_id,)).fetchone()
        if row is None:
            raise KeyError("Session not found.")
        return AgentState.model_validate_json(row[0])

    def list_sessions(self) -> list[dict]:
        # Deliberately do not expose raw logs/prompts in the list view.
        with closing(self._connect()) as db:
            rows = db.execute("SELECT snapshot,updated_at FROM sessions ORDER BY updated_at DESC").fetchall()
        result = []
        for raw, updated in rows:
            state = AgentState.model_validate_json(raw)
            result.append({"session_id": state.session_id, "dataset": state.dataset,
                           "run_id": state.run_id, "status": state.status, "phase": state.phase,
                           "rounds": state.completed_rounds, "model_attempts": state.model_attempts,
                           "revision": state.revision, "runtime_version": state.runtime_version,
                           "updated_at": updated})
        return result

    def events(self, session_id: str, after: int = 0) -> list[dict]:
        self._validate_id(session_id)
        with closing(self._connect()) as db:
            rows = db.execute("SELECT seq,event FROM events WHERE session_id=? AND seq>? ORDER BY seq",
                              (session_id, after)).fetchall()
        return [{"seq": seq, **json.loads(raw)} for seq, raw in rows]
