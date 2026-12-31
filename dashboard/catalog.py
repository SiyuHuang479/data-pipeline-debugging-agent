"""Bounded read-only Airflow API browsing for the dashboard.

Use the same credentials and Airflow 3 API as agent/airflow_tools.py.
No DAG mutation endpoints are exposed.
"""
from __future__ import annotations

import json
import os
import re
from pathlib import Path
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

NAME = re.compile(r"^[A-Za-z0-9_-]+$")


class CatalogError(RuntimeError):
    pass


class AirflowCatalog:
    def __init__(self, root: Path):
        self.root = root

    def datasets(self):
        records = []
        # Discover actual configuration files. Filenames, not input from HTTP,
        # determine which contracts can be selected.
        for path in sorted((self.root / "configs").glob("*.json")):
            if not NAME.fullmatch(path.stem):
                continue
            try:
                config = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(config["dag_id"], str) or not config["dag_id"].strip():
                    continue
                records.append({
                    "dataset": path.stem, "dag_id": config["dag_id"],
                    "input_type": config["input"]["type"],
                    "database_type": config["database"]["type"],
                })
            except (OSError, ValueError, KeyError, TypeError):
                continue
        return records

    def require_dataset(self, name):
        return next((c for c in self.datasets() if c["dataset"] == name), None)

    @staticmethod
    def _request(path, *, token=None, payload=None):
        base = os.getenv("AIRFLOW_API_URL", "http://localhost:8080").rstrip("/")
        headers = {"Accept": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        if payload is not None:
            headers["Content-Type"] = "application/json"
        req = Request(base + path, headers=headers,
                      data=json.dumps(payload).encode() if payload is not None else None,
                      method="POST" if payload is not None else "GET")
        try:
            with urlopen(req, timeout=8) as response:
                return json.loads(response.read().decode("utf-8"))
        except Exception as exc:
            # Do not return token, API response bodies or proxy credentials.
            raise CatalogError(f"Airflow request failed ({type(exc).__name__}). Check Docker, API URL and credentials.") from exc

    def _token(self):
        token = os.getenv("AIRFLOW_TOKEN")
        if token:
            return token
        user, password = os.getenv("AIRFLOW_USERNAME"), os.getenv("AIRFLOW_PASSWORD")
        if not user or not password:
            raise CatalogError("Airflow credentials are missing. Export AIRFLOW_TOKEN or AIRFLOW_USERNAME and AIRFLOW_PASSWORD.")
        data = self._request("/auth/token", payload={"username": user, "password": password})
        if not isinstance(data, dict) or not isinstance(data.get("access_token"), str):
            raise CatalogError("Airflow authentication returned no access token.")
        return data["access_token"]

    def runs(self, dataset=None, limit=25):
        configs = self.datasets()
        selected = [c for c in configs if dataset is None or c["dataset"] == dataset]
        if dataset is not None and not selected:
            raise KeyError(dataset)
        if not selected:
            return {"runs": [], "errors": [{"dataset": None, "message": "No dataset configs found."}]}
        try:
            token = self._token()
        except CatalogError as exc:
            return {"runs": [], "errors": [{"dataset": None, "message": str(exc)}]}
        results, errors = [], []
        for config in selected:
            try:
                # Explicit Airflow pagination; limit applies per dataset, not an
                # unsupported claim about all historical DAG runs.
                path = "/api/v2/dags/" + quote(config["dag_id"], safe="") + "/dagRuns?" + urlencode({
                    "limit": limit, "order_by": "-start_date"
                })
                data = self._request(path, token=token)
                for row in data.get("dag_runs", []):
                    if not isinstance(row, dict) or not row.get("dag_run_id"):
                        continue
                    results.append({"dataset": config["dataset"], "dag_id": config["dag_id"],
                                    "run_id": row["dag_run_id"], "state": row.get("state") or "unknown",
                                    "start_date": row.get("start_date"), "end_date": row.get("end_date")})
            except CatalogError as exc:
                errors.append({"dataset": config["dataset"], "message": str(exc)})
            except (AttributeError, TypeError):
                errors.append({"dataset": config["dataset"], "message": "Unexpected Airflow response format."})
        results.sort(key=lambda r: r["start_date"] or r["run_id"], reverse=True)
        return {"runs": results, "errors": errors}
