"""Shared types and HTTP helper functions for the scenario deployer."""

from __future__ import annotations

import concurrent.futures
import json
import logging
import time
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Callable, Optional

import httpx

logger = logging.getLogger("deployer")

# Indices written by elasticsearch.index workflow steps. Created at deploy so
# the Workflows editor can resolve them (it errors when the target does not
# exist yet, even though the step would auto-create the index at runtime).
WORKFLOW_INDEX_SUFFIXES = (
    "significant-events-audit",
    "remediation-audit",
    "escalation-audit",
    "remediation-queue",
    "daily-report-audit",
    "notify-context",
)

# Workflow indices earlier releases created. Deleted at cleanup and teardown so a
# relaunch on an existing cluster does not leave them behind (chaos-context held the
# channel number, which Nightshift could find and show the audience).
LEGACY_WORKFLOW_INDEX_SUFFIXES = ("chaos-context",)

# Explicit mappings for workflow indices that are *queried* (not only written) before
# the first document arrives: ES|QL rejects SORT on a column an empty index lacks.
WORKFLOW_INDEX_MAPPINGS: dict[str, dict] = {
    # Who triggered each fault, written by the app at trigger time. The notification
    # workflows read user_email from here by the alert's error_type (it used to ride on
    # every fault log record as an event_name JSON blob, which no real component would
    # emit). No channel number: Nightshift can query any index.
    "notify-context": {
        "properties": {
            "@timestamp": {"type": "date"},
            "error_type": {"type": "keyword"},
            "user_email": {"type": "keyword"},
            "callback_url": {"type": "keyword"},
        }
    },
}


# ── Step index registry ─────────────────────────────────────────────────────

class StepIdx(IntEnum):
    """Canonical positions of each deploy step in DeployProgress.steps.

    Keep these in sync with the DeployStep list in ScenarioDeployer.deploy_all().
    Using an enum prevents the magic-number drift that broke _ecs_log_backfill's
    docstring (it said "step 14" but returned 15).
    """
    # Phase A, "dashboard": enough for the green platform dashboard.
    CONNECTIVITY_CHECK   = 0
    ES_URL               = 1
    OTLP_ENDPOINT        = 2
    CLEANUP              = 3
    PLATFORM_SETTINGS    = 4
    STREAM_CREATE        = 5
    DATA_VIEWS           = 6
    DASHBOARDS           = 7
    # Phase B, "investigation": what a fault's alert, Nightshift investigation and
    # RCA workflow need.
    WORKFLOWS            = 8
    KNOWLEDGE_BASE       = 9
    AI_TOOLS             = 10
    AI_AGENT             = 11
    KNOWLEDGE_INDICATORS = 12
    SIGNIFICANT_EVENTS   = 13
    ALERT_RULES          = 14
    # Phase C: history, ML, SLOs and package assets. No fault needs them.
    APM_ROLLUP           = 15
    APM_ANOMALY          = 16
    ECS_LOG_BACKFILL     = 17
    LOGS_ML_JOBS         = 18
    SLOS                 = 19
    INTEGRATIONS         = 20
    OOTB_ALERTS          = 21


# ── Progress reporting ──────────────────────────────────────────────────────

@dataclass
class DeployStep:
    name: str
    status: str = "pending"      # pending | running | ok | failed | skipped
    detail: str = ""
    items_total: int = 0
    items_done: int = 0
    # Wall-clock times (time.time()) set by stamp_times(): when the step was first
    # seen running, and when it was first seen ok/failed/skipped.
    started_at: Optional[float] = None
    finished_at: Optional[float] = None

    @property
    def duration_s(self) -> Optional[float]:
        if self.started_at is None or self.finished_at is None:
            return None
        return round(self.finished_at - self.started_at, 1)


_TERMINAL_STEP_STATUSES = ("ok", "failed", "skipped")


@dataclass
class DeployProgress:
    steps: list[DeployStep] = field(default_factory=list)
    finished: bool = False
    error: str = ""
    otlp_endpoint: str = ""
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    # Deploy phases that are done (#5161). A phase's steps have all run, so the
    # Instruqt track can open a challenge before the whole deploy has finished:
    #   dashboard      the platform dashboard works (generators, stream, data views)
    #   investigation  a triggered fault gets its alert, Nightshift investigation
    #                  and RCA workflow (workflows, wiki runbooks, agent, rules)
    # `finished` still means every step has run.
    phases: dict[str, bool] = field(
        default_factory=lambda: {"dashboard": False, "investigation": False}
    )

    def stamp_times(self, now: Optional[float] = None) -> None:
        """Record when each step starts and ends, from its current status.

        Called on every progress notification, so the step methods don't need to
        track time themselves.  A step that goes straight from pending to a final
        status between two notifications gets a zero duration.
        """
        now = time.time() if now is None else now
        for s in self.steps:
            if s.status == "running" and s.started_at is None:
                s.started_at = now
            elif s.status in _TERMINAL_STEP_STATUSES and s.finished_at is None:
                if s.started_at is None:
                    s.started_at = now
                s.finished_at = now

    def to_dict(self) -> dict:
        total = None
        if self.started_at is not None and self.finished_at is not None:
            total = round(self.finished_at - self.started_at, 1)
        return {
            "finished": self.finished,
            "error": self.error,
            "otlp_endpoint": self.otlp_endpoint,
            "started_at": self.started_at,
            "duration_s": total,
            "phases": dict(self.phases),
            "steps": [
                {
                    "name": s.name,
                    "status": s.status,
                    "detail": s.detail,
                    "items_total": s.items_total,
                    "items_done": s.items_done,
                    "started_at": s.started_at,
                    "duration_s": s.duration_s,
                }
                for s in self.steps
            ],
        }


ProgressCallback = Callable[[DeployProgress], None]


# ── HTTP helpers ────────────────────────────────────────────────────────────

def _kibana_headers(api_key: str, *, content_type: str | None = "application/json") -> dict[str, str]:
    headers = {
        "kbn-xsrf": "true",
        "x-elastic-internal-origin": "kibana",
        "Authorization": f"ApiKey {api_key}",
    }
    if content_type:
        headers["Content-Type"] = content_type
    return headers


def _es_headers(api_key: str, *, content_type: str | None = "application/json") -> dict[str, str]:
    headers = {"Authorization": f"ApiKey {api_key}"}
    if content_type:
        headers["Content-Type"] = content_type
    return headers


# ── Retry helper ────────────────────────────────────────────────────────────

# HTTP statuses that warrant a retry: lock contention (409), rate limit (429),
# and 5xx server errors.
_TRANSIENT_STATUSES = {409, 429, 500, 502, 503, 504}


def _retry_http(
    call: Callable[[], httpx.Response],
    *,
    attempts: int = 4,
    base_delay: float = 0.75,
    label: str = "",
) -> Optional[httpx.Response]:
    """Run an HTTP call with exponential-backoff retries on transient failures.

    Retries on httpx timeouts/network errors and on transient HTTP status codes
    (409 conflict from concurrent shared-resource mutation, 429, 5xx).

    Returns the final httpx.Response (which may still be an error status if all
    retries were exhausted), or None if every attempt raised an exception.
    """
    last_resp: Optional[httpx.Response] = None
    for attempt in range(attempts):
        try:
            resp = call()
            if resp.status_code not in _TRANSIENT_STATUSES:
                return resp
            last_resp = resp
            logger.warning(
                "%s returned HTTP %s (attempt %d/%d)",
                label or "request", resp.status_code, attempt + 1, attempts,
            )
        except (httpx.TimeoutException, httpx.NetworkError) as exc:
            logger.warning(
                "%s raised %s (attempt %d/%d)",
                label or "request", exc.__class__.__name__, attempt + 1, attempts,
            )
        if attempt < attempts - 1:
            time.sleep(base_delay * (2 ** attempt))
    return last_resp


# ── Concurrent bulk indexer ─────────────────────────────────────────────────

# Default workers for deploy-time backfill. Conservative enough for an ESS
# small cluster; raise or lower via the `workers` kwarg if you see 429s.
_BULK_WORKERS = 6


class ConcurrentBulkIndexer:
    """Bulk-index docs into an ES data stream with N requests in flight.

    Feed docs via add(); full batches are dispatched to a thread pool as they
    fill. Call flush() (or use as a context manager) to drain the remainder,
    wait for all in-flight requests, and get the total inserted count.

    Usage::

        with ConcurrentBulkIndexer(url, key, "logs-foo-default", label="foo") as idx:
            for doc in docs:
                idx.add(doc)
            inserted = idx.flush()
    """

    def __init__(
        self,
        elastic_url: str,
        api_key: str,
        data_stream: str,
        *,
        batch_size: int = 500,
        workers: int = _BULK_WORKERS,
        label: str = "",
        timeout: float = 60.0,
        bulk_path: str | None = None,
    ):
        path = bulk_path if bulk_path is not None else f"{data_stream}/_bulk"
        self._url = f"{elastic_url.rstrip('/')}/{path.lstrip('/')}"
        self._headers = _es_headers(api_key, content_type="application/x-ndjson")
        self._batch_size = batch_size
        self._label = label or "bulk"
        self._buffer: list[tuple[dict, dict]] = []
        self._futures: list[concurrent.futures.Future] = []
        self._pool = concurrent.futures.ThreadPoolExecutor(max_workers=workers)
        # httpx.Client is thread-safe; cap open connections to match the pool.
        self._client = httpx.Client(
            timeout=timeout,
            limits=httpx.Limits(
                max_connections=workers,
                max_keepalive_connections=workers,
            ),
        )

    # ── Public API ──────────────────────────────────────────────────────────

    def add(self, doc: dict, *, meta: dict | None = None) -> None:
        """Buffer a document; submit a bulk request when the batch is full.

        ``meta`` is the bulk action line. The default ``{"create": {}}`` targets
        the data stream in the request URL. Pass an ``index`` action when the
        document needs an explicit id.
        """
        self._buffer.append((meta or {"create": {}}, doc))
        if len(self._buffer) >= self._batch_size:
            self._submit(self._buffer)
            self._buffer = []   # new list — the old reference lives in the future

    def flush(self) -> int:
        """Submit remaining buffer, wait for all in-flight batches, return
        total docs successfully indexed. Safe to call multiple times (idempotent
        once buffer and futures are drained)."""
        if self._buffer:
            self._submit(self._buffer)
            self._buffer = []
        inserted = 0
        for future in concurrent.futures.as_completed(self._futures):
            try:
                inserted += future.result()
            except Exception as exc:
                logger.warning("%s batch raised: %s", self._label, exc)
        self._futures.clear()
        return inserted

    def close(self) -> None:
        self._pool.shutdown(wait=True)
        self._client.close()

    def __enter__(self) -> "ConcurrentBulkIndexer":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            self.flush()   # no-op if caller already flushed
        finally:
            self.close()
        return False

    # ── Internal ────────────────────────────────────────────────────────────

    def _submit(self, docs: list[tuple[dict, dict]]) -> None:
        future = self._pool.submit(self._send_batch, docs)
        self._futures.append(future)

    def _send_batch(self, docs: list[tuple[dict, dict]]) -> int:
        """Build NDJSON, POST to _bulk, return count of successfully written docs."""
        lines: list[str] = []
        for meta, doc in docs:
            lines.append(json.dumps(meta))
            lines.append(json.dumps(doc))
        body = "\n".join(lines) + "\n"

        resp = _retry_http(
            lambda: self._client.post(self._url, content=body, headers=self._headers),
            label=self._label,
        )
        if resp is None:
            logger.warning("%s: no response after retries, batch dropped", self._label)
            return 0
        if resp.status_code >= 300:
            logger.warning(
                "%s bulk failed: HTTP %d %s",
                self._label, resp.status_code, resp.text[:200],
            )
            return 0

        result = resp.json()
        items = result.get("items", [])
        ok = 0
        for item in items:
            op = next(iter(item), None)
            status = (item.get(op) or {}).get("status") if op else None
            if status in (200, 201):
                ok += 1
            elif result.get("errors") and op:
                err = (item.get(op) or {}).get("error")
                if err:
                    logger.warning(
                        "%s bulk error: %s", self._label, json.dumps(err)[:200]
                    )
                    break
        return ok
