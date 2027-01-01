"""Manage one local CLI investigation process; no shell or write tools.

SQLite remains the source of truth. The HTTP server never runs Gemini in a
request handler or edits the harness's checkpoint state itself.
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import uuid
from dataclasses import dataclass
from pathlib import Path


class JobConflict(RuntimeError):
    pass


@dataclass
class Job:
    session_id: str
    dataset: str
    run_id: str
    process: subprocess.Popen
    log_path: Path
    pause_requested: bool = False
    initial_revision: int = 0


class JobManager:
    def __init__(self, root, store, *, popen=subprocess.Popen):
        self.root = Path(root)
        self.store = store
        self.popen = popen
        self._lock = threading.RLock()
        self._jobs: dict[str, Job] = {}

    def job(self, session_id):
        with self._lock:
            return self._jobs.get(session_id)

    def jobs(self):
        with self._lock:
            return list(self._jobs.values())

    def _assert_available(self):
        if any(j.process.poll() is None for j in self._jobs.values()):
            raise JobConflict("Another dashboard investigation is active. Pause it or wait for completion.")

    def _spawn(self, session_id, dataset, run_id, args, *, initial_revision=0):
        self._assert_available()
        logs = self.store.path.parent / "web_logs"
        logs.mkdir(mode=0o700, exist_ok=True)
        log_path = logs / f"{session_id}.log"
        command = [sys.executable, "-u", str(self.root / "agent/debug_agent_harness.py"),
                   "--db", str(self.store.path), *args]
        # Retain diagnostics locally, never send subprocess stdout or stderr
        # to clients. The SSE stream comes only from committed DB events.
        fd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "ab") as output:
            os.fchmod(output.fileno(), 0o600)
            proc = self.popen(command, cwd=self.root, stdout=output, stderr=subprocess.STDOUT,
                              stdin=subprocess.DEVNULL, start_new_session=True)
        self._jobs[session_id] = Job(session_id, dataset, run_id, proc, log_path, initial_revision=initial_revision)
        return session_id

    def start(self, dataset, run_id, question=None, enable_rag=True, enable_memory=True):
        with self._lock:
            session_id = uuid.uuid4().hex
            args = ["start", dataset, "--run-id=" + run_id, "--session-id=" + session_id]
            if question:
                args.append("--question=" + question)
            if not enable_rag:
                args.append("--no-rag")
            if not enable_memory:
                args.append("--no-memory")
            self._spawn(session_id, dataset, run_id, args)
            return session_id

    def resume(self, session_id):
        with self._lock:
            self._assert_available()
            state = self.store.load(session_id)
            if state.status not in {"paused", "running"}:
                raise JobConflict("Only a paused or interrupted session can resume.")
            # Existing POSIX session lock prevents racing a CLI worker.
            # Release the availability probe before the real worker acquires it.
            try:
                with self.store.lock(session_id):
                    pass
            except Exception as exc:
                raise JobConflict("Session is active in another process.") from exc
            return self._spawn(session_id, state.dataset, state.run_id, ["resume", session_id], initial_revision=state.revision)

    def pause(self, session_id):
        with self._lock:
            job = self._jobs.get(session_id)
            if job is None or job.process.poll() is not None:
                raise JobConflict("No active dashboard process for this session.")
            try:
                state = self.store.load(session_id)
            except KeyError as exc:
                raise JobConflict("Session is still initializing; wait for its first checkpoint.") from exc
            if state.status != "running":
                raise JobConflict("Session is no longer running.")
            if not job.pause_requested:
                # The existing runtime catches KeyboardInterrupt and checkpoints
                # the last consistent state. Do not mark a pause successful yet.
                try:
                    job.process.send_signal(signal.SIGINT)
                except ProcessLookupError as exc:
                    raise JobConflict("Process already exited.") from exc
                job.pause_requested = True

    def shutdown(self):
        with self._lock:
            active = [j for j in self._jobs.values() if j.process.poll() is None]
        for job in active:
            try:
                if not job.pause_requested:
                    job.process.send_signal(signal.SIGINT)
                job.process.wait(timeout=6)
            except subprocess.TimeoutExpired:
                # A hard interruption can leave a running snapshot; the CLI
                # lock is released by process death and the session is resumable.
                job.process.terminate()
                try:
                    job.process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    job.process.kill()
                    job.process.wait(timeout=2)
            except ProcessLookupError:
                pass
