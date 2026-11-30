"""DataViewsMixin — data view deploy methods."""

from __future__ import annotations

import logging
import time
import urllib.parse

import httpx

from elastic_config.deployer_base import _es_headers, _kibana_headers, _retry_http, ProgressCallback, StepIdx

logger = logging.getLogger("deployer")

# Kibana rejects a data view whose pattern matches no index. The data views now come
# a minute or so after the generators start (#5161), so a pattern can still be empty.
_VIEW_INDEX_WAIT_S = 60.0
_VIEW_INDEX_POLL_S = 5.0


class DataViewsMixin:

    def _view_pattern_has_data(self, client: httpx.Client, title: str) -> bool:
        """True unless Elasticsearch says that no index, alias or data stream matches
        the data view title. Errors and unexpected answers count as True, so they never
        hold up the deploy."""
        try:
            resp = client.get(
                f"{self.elastic_url}/_resolve/index/{urllib.parse.quote(title, safe=',*')}",
                headers=_es_headers(self.api_key),
                params={"ignore_unavailable": "true", "expand_wildcards": "open"},
            )
            if resp.status_code >= 300:
                return True
            body = resp.json()
        except (httpx.HTTPError, ValueError):
            return True
        if not isinstance(body, dict) or not {"indices", "aliases", "data_streams"} & body.keys():
            return True
        return bool(body.get("indices") or body.get("aliases") or body.get("data_streams"))

    def _wait_for_view_indices(self, client: httpx.Client, views: list[dict], step, notify) -> None:
        """Wait up to _VIEW_INDEX_WAIT_S for the data views the platform dashboard's
        panels use (logs, traces, metrics) to match some data. Then return either way.
        The others are left out: the ECS logs view, for one, has no data until the
        backfill in the last phase, and Kibana creates it anyway."""
        dashboard_ids = {f"logs.otel.{self.ns}", f"traces.otel.{self.ns}", f"metrics.otel.{self.ns}"}
        pending = [
            v["data_view"]["title"] for v in views
            if v.get("data_view", {}).get("id") in dashboard_ids
        ]
        deadline = time.monotonic() + _VIEW_INDEX_WAIT_S
        while True:
            pending = [t for t in pending if not self._view_pattern_has_data(client, t)]
            if not pending:
                return
            if time.monotonic() >= deadline:
                logger.warning("Data views: no data yet for %s; creating them anyway", ", ".join(pending))
                return
            step.detail = f"Waiting for data in {', '.join(pending)}"
            notify(self.progress)
            time.sleep(_VIEW_INDEX_POLL_S)

    def _deploy_data_views(self, client: httpx.Client, notify: ProgressCallback):
        step = self._step(StepIdx.DATA_VIEWS)
        step.status = "running"
        notify(self.progress)

        views = [
            # Unified scenario logs view — exec dashboard panels query through
            # this. Includes both the OTel and ECS wired-stream partitions so
            # cross-source queries (e.g. AI Assistant investigations) work.
            {
                "data_view": {
                    "id": f"logs.otel.{self.ns}",
                    "title": (
                        f"logs.otel.{self.ns},logs.otel.{self.ns}.*,"
                        f"logs.ecs.{self.ns},logs.ecs.{self.ns}.*,"
                        "logs-*"
                    ),
                    "name": f"{self.scenario.scenario_name} Logs",
                    "timeFieldName": "@timestamp",
                },
                "override": True,
            },
            # Dedicated ECS partition view — drives the "create a dashboard
            # from this index" Agent Builder skill demo. The visualization
            # skill resolves `logs.ecs.{ns}` to this data view.
            {
                "data_view": {
                    "id": f"logs.ecs.{self.ns}",
                    "title": f"logs.ecs.{self.ns},logs.ecs.{self.ns}.*",
                    "name": f"{self.scenario.scenario_name} Logs (ECS)",
                    "timeFieldName": "@timestamp",
                },
                "override": True,
            },
            # OTel-standard views — required by shipped [OTel] dashboards
            {
                "data_view": {
                    "id": "logs-*",
                    "title": "logs-*",
                    "name": "logs-*",
                    "timeFieldName": "@timestamp",
                },
                "override": True,
            },
            {
                "data_view": {
                    "id": f"traces.otel.{self.ns}",
                    "title": "traces-*",
                    "name": f"{self.scenario.scenario_name} Traces",
                    "timeFieldName": "@timestamp",
                },
                "override": True,
            },
            {
                "data_view": {
                    "id": f"metrics.otel.{self.ns}",
                    "title": "metrics-*",
                    "name": f"{self.scenario.scenario_name} Metrics",
                    "timeFieldName": "@timestamp",
                },
                "override": True,
            },
            # Required by [OTel] Host Details dashboards. allowNoIndex lets
            # Kibana create this view even when the host-metrics receiver index
            # hasn't been populated yet (e.g. OTel collector not yet running).
            {
                "data_view": {
                    "id": "metrics-hostmetricsreceiver.otel-*",
                    "title": "metrics-hostmetricsreceiver.otel-*",
                    "name": "metrics-hostmetricsreceiver.otel-*",
                    "timeFieldName": "@timestamp",
                    "allowNoIndex": True,
                },
                "override": True,
            },
        ]

        self._wait_for_view_indices(client, views, step, notify)
        step.detail = ""

        step.items_total = len(views)
        created = 0
        failures: list[str] = []
        deferred: list[str] = []
        for view in views:
            view_id = view.get("data_view", {}).get("id", "<unknown>")
            allow_no_index = view.get("data_view", {}).get("allowNoIndex", False)
            resp = _retry_http(
                lambda: client.post(
                    f"{self.kibana_url}/api/data_views/data_view",
                    headers=_kibana_headers(self.api_key),
                    json=view,
                ),
                label=f"create data view {view_id}",
            )
            if resp is not None and resp.status_code < 300:
                created += 1
                step.items_done = created
                notify(self.progress)
            elif resp is not None and resp.status_code == 404 and allow_no_index:
                # Kibana rejects creation when no indices match the pattern yet.
                # allowNoIndex views are safe to defer — the view becomes usable
                # automatically once the OTel collector starts populating the index.
                deferred.append(view_id)
            else:
                status = getattr(resp, "status_code", "error")
                failures.append(f"{view_id} (HTTP {status})")

        if failures:
            step.status = "failed"
            step.detail = (
                f"Created {created}/{len(views)} data views; failed: {', '.join(failures)}"
                + (f"; deferred: {', '.join(deferred)}" if deferred else "")
            )
        elif deferred:
            step.status = "ok"
            step.detail = (
                f"Created {created} data views; "
                f"{len(deferred)} deferred (index not yet available)"
            )
        else:
            step.status = "ok"
            step.detail = f"Created {created} data views"
        notify(self.progress)

    def _cleanup_data_views(self, client: httpx.Client) -> tuple[int, int]:
        """Delete data views belonging to this scenario (matched by name prefix).

        Returns ``(deleted, remaining)`` — remaining > 0 means some views could
        not be removed even after retries (e.g. persistent API errors).
        """
        scenario_prefix = f"{self.scenario.scenario_name} "
        deleted = 0

        def _list_views() -> list[dict]:
            resp = _retry_http(
                lambda: client.get(
                    f"{self.kibana_url}/api/data_views",
                    headers=_kibana_headers(self.api_key),
                ),
                label="list data views",
            )
            if resp is None or resp.status_code >= 300:
                return []
            try:
                return resp.json().get("data_view", [])
            except Exception:
                return []

        for view in _list_views():
            if not view.get("name", "").startswith(scenario_prefix):
                continue
            view_id = view.get("id", "")
            if not view_id:
                continue
            encoded_id = urllib.parse.quote(view_id, safe="")
            r = _retry_http(
                lambda: client.delete(
                    f"{self.kibana_url}/api/data_views/data_view/{encoded_id}",
                    headers=_kibana_headers(self.api_key),
                ),
                label=f"delete data view {view_id}",
            )
            if r is not None and (r.status_code < 300 or r.status_code == 404):
                deleted += 1

        # Verify: count any remaining views still matching this scenario.
        remaining = sum(
            1 for v in _list_views() if v.get("name", "").startswith(scenario_prefix)
        )
        return deleted, remaining
