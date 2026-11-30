"""Scenario deployer — replaces setup-all.sh and sub-scripts with Python.

Deploys a scenario's Elastic config (workflows, agent, tools, KB, significant
events, dashboard, alerting) to an Elastic Cloud environment.
"""

from __future__ import annotations

import logging
import time
from contextlib import contextmanager
from typing import Any

import httpx

from scenario_engine.base import BaseScenario

from elastic_config.deployer_base import (
    DeployStep,
    DeployProgress,
    ProgressCallback,
    StepIdx,
    WORKFLOW_INDEX_SUFFIXES,
    LEGACY_WORKFLOW_INDEX_SUFFIXES,
    _kibana_headers,
    _es_headers,
)
from elastic_config.deployer_otlp import OtlpMixin
from elastic_config.deployer_platform import PlatformMixin
from elastic_config.deployer_integrations import IntegrationsMixin
from elastic_config.deployer_package_templates import PackageTemplatesMixin
from elastic_config.deployer_apm import ApmMixin
from elastic_config.deployer_aiops import AiopsMixin
from elastic_config.deployer_backfill import BackfillMixin
from elastic_config.deployer_slos import SloMixin
from elastic_config.deployer_workflows import WorkflowsMixin
from elastic_config.deployer_workflow_templates import WorkflowTemplatesMixin
from elastic_config.deployer_kb import KbMixin
from elastic_config.deployer_agent import AgentMixin
from elastic_config.deployer_skills import SkillsMixin
from elastic_config.deployer_streams import StreamsMixin
from elastic_config.deployer_views import DataViewsMixin
from elastic_config.deployer_dashboard import DashboardMixin
from elastic_config.deployer_alerting import AlertingMixin, is_scenario_alert_rule

logger = logging.getLogger("deployer")


def _dashboard_objects_to_delete(namespace: str) -> list[dict[str, str]]:
    """Saved-object specs for the dashboards and their tag created for this namespace."""
    return [
        {"type": "dashboard", "id": f"{namespace}-exec-dashboard"},
        {"type": "dashboard", "id": f"{namespace}-business-exec-dashboard"},
        # Created by generate_exec_dashboard._tag_saved_object
        {"type": "tag", "id": f"tag-{namespace}"},
    ]


# ── Main deployer class ────────────────────────────────────────────────────

class ScenarioDeployer(
    OtlpMixin,
    PlatformMixin,
    IntegrationsMixin,
    PackageTemplatesMixin,
    ApmMixin,
    BackfillMixin,
    AiopsMixin,
    SloMixin,
    WorkflowsMixin,
    WorkflowTemplatesMixin,
    KbMixin,
    AgentMixin,
    SkillsMixin,
    StreamsMixin,
    DataViewsMixin,
    DashboardMixin,
    AlertingMixin,
):
    """Deploys a scenario's full Elastic configuration."""

    def __init__(
        self,
        scenario: BaseScenario,
        elastic_url: str,
        kibana_url: str,
        api_key: str,
        kibana_proxy: str = "",
        cloud_api_key: str = "",
    ):
        self.scenario = scenario
        self.elastic_url = elastic_url.strip().rstrip("/")
        self.kibana_url = kibana_url.strip().rstrip("/")
        self.api_key = api_key.strip()
        # kibana_display_url is used in user-facing links (workflows, agent).
        # Falls back to the real kibana_url if no proxy is configured.
        self.kibana_display_url = kibana_proxy.strip().rstrip("/") or self.kibana_url
        self.cloud_api_key = cloud_api_key.strip() if cloud_api_key else ""
        self.ns = scenario.namespace
        self.progress = DeployProgress()
        self._workflow_ids: dict[str, str] = {}     # name fragment -> workflow ID
        self._created_tool_ids: list[str] = []     # tools that were actually created
        self._created_skill_ids: list[str] = []    # skill IDs attached to the agent
        # Cached (build_flavor, version_number) from /api/status, e.g.
        # ("serverless", "9.6.0") or ("traditional", "9.5.3").
        # Populated in _check_connectivity once Kibana is reachable.
        self._kibana_env: tuple[str, str] = ("", "")

    def _is_elastic_cloud(self) -> bool:
        """Detect ECH (Elastic Cloud Hosted) from Kibana URL pattern.

        Excludes serverless projects: they share the .kb.*.elastic.cloud suffix
        but live on a different management API and accept different config
        mechanisms.  Use _is_serverless() to distinguish them.
        """
        return (
            ".kb." in self.kibana_url
            and ".elastic.cloud" in self.kibana_url
            and not self._is_serverless()
        )

    def _is_serverless(self) -> bool:
        """Return True if the target Kibana is a serverless project."""
        return self._kibana_env[0] == "serverless"

    def _kibana_version_ge(self, major: int, minor: int) -> bool:
        """Return True if the cached Kibana version is >= major.minor.

        Parses defensively — SNAPSHOT suffixes and pre-release tags are ignored.
        Returns False if the version string was never populated.
        """
        raw = self._kibana_env[1]
        if not raw:
            return False
        try:
            parts = raw.split("-")[0].split(".")
            v_major, v_minor = int(parts[0]), int(parts[1]) if len(parts) > 1 else 0
            return (v_major, v_minor) >= (major, minor)
        except (ValueError, IndexError):
            return False

    def _stack_generation(self) -> str:
        """Which Kibana generation the version-specific deploy code should target.

        "serverless" — serverless project (always current Kibana; flags are managed
                       by Elastic, so no runtime/plan gates can be set from here)
        "9.6"        — Kibana >= 9.6 (Nightshift feature flags, query streams)
        "9.5"        — anything older, and the default when the version is unknown
                       (o11y-launch-demo's proven path)

        Version-specific code is split into ``*_95`` / ``*_96`` / ``*_serverless``
        methods behind a dispatcher that calls this.  Grep ``[9.5]`` to find what
        can be deleted once 9.5 support is dropped.
        """
        if self._is_serverless():
            return "serverless"
        return "9.6" if self._kibana_version_ge(9, 6) else "9.5"

    # ── Public API ─────────────────────────────────────────────────────

    def deploy_all(self, callback: ProgressCallback | None = None, on_otlp_ready=None) -> DeployProgress:
        """Run the full deployment pipeline.  Returns progress summary."""
        # Three phases (#5161); StepIdx lists the same order. The Instruqt track opens
        # a challenge as soon as the phase it needs is done (progress.phases).
        self.progress = DeployProgress(steps=[
            # Phase A, "dashboard"
            DeployStep("Connectivity check"),           # 0
            DeployStep("Derive Elasticsearch URL"),     # 1
            DeployStep("Derive OTLP endpoint"),         # 2
            DeployStep("Clean up old artifacts"),       # 3
            DeployStep("Configure platform settings"),  # 4
            DeployStep("Create scenario stream"),       # 5
            DeployStep("Create data views", items_total=6),  # 6
            DeployStep("Import Kibana dashboards"),     # 7
            # Phase B, "investigation"
            DeployStep("Deploy workflows", items_total=5),  # 8
            DeployStep("Index knowledge base", items_total=20),  # 9
            DeployStep("Deploy AI agent tools", items_total=7),  # 10
            DeployStep("Create AI agent"),              # 11
            DeployStep("Generate knowledge indicators"),  # 12
            DeployStep("Create significant events", items_total=20),  # 13
            DeployStep("Create alert rules", items_total=20),  # 14
            # Phase C
            DeployStep("Generate APM rollup data"),     # 15
            DeployStep("Enable APM anomaly detection"), # 16
            DeployStep("Backfill raw ECS access logs"), # 17
            DeployStep("Enable logs + metrics ML jobs"), # 18
            DeployStep("Create SLOs", items_total=3),  # 19
            DeployStep("Install OTel integrations", items_total=5),  # 20
            DeployStep("Create OOTB alerts, SLOs and ML jobs"),  # 21
        ])
        _callback = callback or (lambda p: None)

        def _notify(p: DeployProgress) -> None:
            p.stamp_times()
            _callback(p)

        # Seconds per deploy_all call, logged as one line at the end (#5161). Unlike the
        # per-step times, these cover every second of the deploy, including work a step
        # method does before or after its notifications.
        timings: list[tuple[str, float]] = []

        @contextmanager
        def _timed(label: str):
            t0 = time.monotonic()
            try:
                yield
            finally:
                timings.append((label, time.monotonic() - t0))

        self.progress.started_at = time.time()
        _notify(self.progress)

        try:
            with httpx.Client(timeout=60.0, verify=True) as client:
                with _timed("connectivity"):
                    self._check_connectivity(client, _notify)
                with _timed("elastic_url"):
                    self._report_elastic_url_step(_notify)
                with _timed("otlp"):
                    self._derive_otlp_step(client, _notify)
                with _timed("cleanup"):
                    self._cleanup_all_scenarios_step(client, _notify)
                with _timed("platform_settings"):
                    self._configure_platform_settings(client, _notify)
                # Fire the early-start hook after platform settings so _enable
                # runs before log generators write to logs.ecs — otherwise the
                # plain logs.ecs index blocks wired-stream creation and the
                # per-scenario logs.otel.<ns> fork never succeeds.
                # A hook failure must never abort the rest of the deploy.
                if on_otlp_ready is not None and self.progress.otlp_endpoint:
                    try:
                        with _timed("start_generators"):
                            on_otlp_ready(self.progress.otlp_endpoint)
                    except Exception:
                        logger.warning(
                            "on_otlp_ready hook raised an exception; ignoring",
                            exc_info=True,
                        )
                # Phase A ends with the dashboard. The fork needs the generators' data
                # in logs.otel; the data views need the fork; the dashboard needs the
                # data views.
                with _timed("stream"):
                    self._deploy_scenario_stream(client, _notify)
                with _timed("data_views"):
                    self._deploy_data_views(client, _notify)
                with _timed("dashboards"):
                    self._deploy_dashboard(client, _notify)
                if self._is_serverless():
                    # Challenge 1 opens Nightshift, so finish its onboarding here: press
                    # "Proceed" past Add data, so it looks for first investigations in the
                    # telemetry that is now flowing. Create the stream's Nightshift source
                    # first (the knowledge indicators step reuses it): that cancels the
                    # LLM run Kibana starts for a new source, before onboarding can race it.
                    with _timed("nightshift_onboarding"):
                        self._ensure_source_serverless(client)
                        self._start_nightshift_onboarding(client)
                self.progress.phases["dashboard"] = True
                _notify(self.progress)

                # Phase B: tools need the workflows and the KB; the agent needs the
                # tools; the rules need the workflows and the stream. The agent must
                # exist before a fault: the RCA workflow its alert starts runs it.
                with _timed("workflows"):
                    self._deploy_workflows(client, _notify)
                with _timed("knowledge_base"):
                    self._deploy_knowledge_base(client, _notify)
                with _timed("tools"):
                    self._deploy_tools(client, _notify)
                with _timed("agent"):
                    self._deploy_agent(client, _notify)
                with _timed("knowledge_indicators"):
                    self._deploy_knowledge_indicators(client, _notify)
                with _timed("significant_events"):
                    self._deploy_significant_events(client, _notify)
                with _timed("alerting"):
                    self._deploy_alerting(client, _notify)
                self.progress.phases["investigation"] = True
                _notify(self.progress)

                # Phase C: history, ML, SLOs and package assets. The rollup sets the
                # metrics look-back the backfill relies on; the APM ML job starts
                # here and trains while the rest runs; the logs/metrics ML jobs need
                # the backfill; the OOTB assets need the integrations.
                with _timed("apm_rollup"):
                    self._deploy_apm_rollup(client, _notify)
                with _timed("apm_ml_setup"):
                    self._setup_apm_anomaly_detection(client, _notify)
                with _timed("backfill"):
                    self._deploy_ecs_log_backfill(client, _notify)
                with _timed("logs_metrics_ml"):
                    self._deploy_logs_ml_jobs(client, _notify)
                with _timed("slos"):
                    self._deploy_slos(client, _notify)
                with _timed("integrations"):
                    self._install_integrations(client, _notify)
                with _timed("ootb"):
                    self._create_ootb_package_templates(client, _notify)
                # Block on APM datafeed catch-up now; should be near-instant
                # since ES has been training throughout the steps above.
                with _timed("apm_ml_catchup"):
                    self._finalize_apm_anomaly_detection(client, _notify)
                # Spawn a background thread that waits for all services to appear
                # in traces, then re-runs the SLO workflow to capture the full set.
                # Returns immediately; never blocks or raises.
                self._schedule_slo_refresh()
        except Exception as exc:
            self.progress.error = str(exc)
            logger.exception("Deployment failed")

        self.progress.finished = True
        self.progress.finished_at = time.time()
        _notify(self.progress)
        logger.info(
            "Deploy timings: %s, total=%.1fs",
            ", ".join(f"{label}={secs:.1f}s" for label, secs in timings),
            self.progress.finished_at - self.progress.started_at,
        )
        return self.progress

    def detect_existing(self) -> dict[str, Any]:
        """Check if this scenario is already deployed."""
        found = {}
        try:
            with httpx.Client(timeout=15.0, verify=True) as client:
                # Check KB index
                resp = client.head(
                    f"{self.elastic_url}/{self.ns}-knowledge-base",
                    headers=_es_headers(self.api_key),
                )
                found["knowledge_base"] = resp.status_code == 200

                # Check dashboard
                resp = client.post(
                    f"{self.kibana_url}/api/saved_objects/_export",
                    headers=_kibana_headers(self.api_key),
                    json={"objects": [{"type": "dashboard", "id": f"{self.ns}-exec-dashboard"}],
                           "includeReferencesDeep": False},
                )
                found["dashboard"] = resp.status_code < 300

                # Check alert rules
                resp = client.get(
                    f"{self.kibana_url}/api/alerting/rules/_find?per_page=1&filter=alert.attributes.tags:{self.ns}",
                    headers=_kibana_headers(self.api_key),
                )
                if resp.status_code < 300:
                    data = resp.json()
                    found["alert_rules"] = data.get("total", 0)
                else:
                    found["alert_rules"] = 0

                if self._stack_generation() == "serverless":
                    # [serverless] the chaos rules are Universal (v2) rules
                    name = self.scenario.scenario_name
                    resp = client.get(
                        f"{self.kibana_url}/api/alerting/v2/rules",
                        params={"per_page": 100, "search": name},
                        headers=_kibana_headers(self.api_key),
                    )
                    if resp.status_code < 300:
                        found["alert_rules"] += sum(
                            1 for r in resp.json().get("items", [])
                            if is_scenario_alert_rule(r, self.ns, name)
                        )
        except Exception as exc:
            found["error"] = str(exc)

        found["deployed"] = found.get("knowledge_base", False) or found.get("dashboard", False)
        return found

    def _teardown_scenario(self, client: httpx.Client) -> dict[str, Any]:
        """Remove all artifacts for the current scenario using the provided client.

        Shared by teardown() and the deploy pre-cleanup step so both paths use
        identical logic.
        """
        results = {}

        # Delete KB index
        resp = client.delete(
            f"{self.elastic_url}/{self.ns}-knowledge-base",
            headers=_es_headers(self.api_key),
        )
        results["knowledge_base"] = resp.status_code < 300
        if self._is_serverless():
            results["wiki_runbooks_deleted"] = self._cleanup_wiki_runbooks(client)
            results["nightshift_context_removed"] = self._set_nightshift_context(client, None)

        # Delete audit indices and remediation queue (and indices earlier releases made)
        for suffix in WORKFLOW_INDEX_SUFFIXES + LEGACY_WORKFLOW_INDEX_SUFFIXES:
            client.delete(
                f"{self.elastic_url}/{self.ns}-{suffix}",
                headers=_es_headers(self.api_key),
            )

        # Delete workflows
        results["workflows_deleted"] = self._cleanup_workflows(client)

        # Delete alert rules
        alerts_deleted, alerts_remaining = self._cleanup_alerts(client)
        results["alerts_deleted"] = alerts_deleted
        results["alerts_remaining"] = alerts_remaining

        # Delete agent + tools
        self._cleanup_agent(client)

        # Delete ML jobs FIRST so datafeeds don't error on missing indices
        self._cleanup_aiops_ml(client)
        results["aiops_ml_cleaned"] = True

        # Delete service stream (also removes its significant events)
        self._delete_stream(client)

        # Delete raw ECS stream + data stream
        self._delete_ecs_stream(client)
        results["ecs_stream_deleted"] = True

        # Delete dashboard
        resp = client.post(
            f"{self.kibana_url}/api/saved_objects/_bulk_delete",
            headers=_kibana_headers(self.api_key),
            json=_dashboard_objects_to_delete(self.ns),
        )
        results["dashboard"] = resp.status_code < 300

        # Delete APM ML jobs and datafeeds
        self._cleanup_apm_ml(client)
        results["apm_ml_cleaned"] = True

        # Delete APM rollup data streams (synthetic backfill) so the next
        # deploy's ML job trains on a clean baseline rather than cumulative
        # history including prior live fault periods.
        self._cleanup_apm_rollup(client)
        results["apm_rollup_cleaned"] = True

        # Delete SLOs
        results["slos_deleted"] = self._cleanup_slos(client)

        # Delete cases created by workflows
        results["cases_deleted"] = self._cleanup_cases(client, self.ns)

        # Delete scenario-named data views
        views_deleted, views_remaining = self._cleanup_data_views(client)
        results["data_views_deleted"] = views_deleted
        results["data_views_remaining"] = views_remaining

        return results

    def teardown(self) -> dict[str, Any]:
        """Remove scenario-specific resources from Elastic."""
        with httpx.Client(timeout=90.0, verify=True) as client:
            return self._teardown_scenario(client)

    def teardown_with_progress(self, callback: ProgressCallback | None = None) -> DeployProgress:
        """Remove scenario resources with staged progress reporting."""
        progress = DeployProgress(steps=[
            DeployStep("Stop generators"),              # 0
            DeployStep("Delete workflows"),             # 1
            DeployStep("Delete alert rules"),           # 2
            DeployStep("Delete APM ML jobs"),           # 3
            DeployStep("Delete AI agent, tools & conversations"),  # 4
            DeployStep("Delete knowledge base"),        # 5
            DeployStep("Delete audit indices"),         # 6
            DeployStep("Delete dashboard"),             # 7
            DeployStep("Delete service stream"),         # 8
            DeployStep("Delete SLOs"),                  # 9
            DeployStep("Delete cases"),                 # 10
            DeployStep("Delete data views"),            # 11
        ])
        _notify = callback or (lambda p: None)
        _notify(progress)

        # Step 0: generators — caller stops them before invoking this method
        progress.steps[0].status = "ok"
        progress.steps[0].detail = "Generators stopped"
        _notify(progress)

        try:
            with httpx.Client(timeout=90.0, verify=True) as client:
                # Step 1: Delete workflows
                step = progress.steps[1]
                step.status = "running"
                _notify(progress)
                try:
                    deleted = self._cleanup_workflows(client)
                    step.status = "ok"
                    step.detail = f"Deleted {deleted} workflows"
                except Exception as exc:
                    step.status = "failed"
                    step.detail = str(exc)
                _notify(progress)

                # Step 2: Delete alert rules
                step = progress.steps[2]
                step.status = "running"
                _notify(progress)
                try:
                    deleted, remaining = self._cleanup_alerts(client)
                    if remaining > 0:
                        step.status = "failed"
                        step.detail = f"Deleted {deleted} alert rules — {remaining} still present after retries"
                    else:
                        step.status = "ok"
                        step.detail = f"Deleted {deleted} alert rules"
                except Exception as exc:
                    step.status = "failed"
                    step.detail = str(exc)
                _notify(progress)

                # Step 3: Delete APM + AIOps ML jobs — before the streams, so datafeeds
                # don't error on missing indices (same order as _teardown_scenario)
                step = progress.steps[3]
                step.status = "running"
                _notify(progress)
                try:
                    self._cleanup_apm_ml(client)
                    self._cleanup_apm_rollup(client)
                    self._cleanup_aiops_ml(client)
                    step.status = "ok"
                    step.detail = "APM and AIOps ML jobs, datafeeds, and rollup data removed"
                except Exception as exc:
                    step.status = "failed"
                    step.detail = str(exc)
                _notify(progress)

                # Step 4: Delete agent + tools + conversations
                step = progress.steps[4]
                step.status = "running"
                _notify(progress)
                try:
                    deleted_convs = self._cleanup_agent(client)
                    step.status = "ok"
                    step.detail = f"Agent and tools removed, {deleted_convs} conversation(s) deleted"
                except Exception as exc:
                    step.status = "failed"
                    step.detail = str(exc)
                _notify(progress)

                # Step 5: Delete knowledge base
                step = progress.steps[5]
                step.status = "running"
                _notify(progress)
                try:
                    resp = client.delete(
                        f"{self.elastic_url}/{self.ns}-knowledge-base",
                        headers=_es_headers(self.api_key),
                    )
                    step.status = "ok"
                    step.detail = "KB index deleted" if resp.status_code < 300 else "KB index not found"
                    if self._is_serverless():
                        deleted_pages = self._cleanup_wiki_runbooks(client)
                        step.detail += f"; {deleted_pages} Wiki runbook(s) deleted"
                        if self._set_nightshift_context(client, None):
                            step.detail += "; Nightshift context removed"
                except Exception as exc:
                    step.status = "failed"
                    step.detail = str(exc)
                _notify(progress)

                # Step 6: Delete audit indices
                step = progress.steps[6]
                step.status = "running"
                _notify(progress)
                try:
                    deleted = 0
                    for suffix in WORKFLOW_INDEX_SUFFIXES:
                        r = client.delete(
                            f"{self.elastic_url}/{self.ns}-{suffix}",
                            headers=_es_headers(self.api_key),
                        )
                        if r.status_code < 300:
                            deleted += 1
                    for suffix in LEGACY_WORKFLOW_INDEX_SUFFIXES:
                        client.delete(
                            f"{self.elastic_url}/{self.ns}-{suffix}",
                            headers=_es_headers(self.api_key),
                        )
                    step.status = "ok"
                    step.detail = f"Deleted {deleted} audit indices"
                except Exception as exc:
                    step.status = "failed"
                    step.detail = str(exc)
                _notify(progress)

                # Step 7: Delete dashboard
                step = progress.steps[7]
                step.status = "running"
                _notify(progress)
                try:
                    resp = client.post(
                        f"{self.kibana_url}/api/saved_objects/_bulk_delete",
                        headers=_kibana_headers(self.api_key),
                        json=_dashboard_objects_to_delete(self.ns),
                    )
                    step.status = "ok"
                    step.detail = "Dashboards deleted" if resp.status_code < 300 else "Dashboard delete incomplete"
                except Exception as exc:
                    step.status = "failed"
                    step.detail = str(exc)
                _notify(progress)

                # Step 8: Delete service streams (OTel + raw ECS)
                step = progress.steps[8]
                step.status = "running"
                _notify(progress)
                try:
                    otel_ok = self._delete_stream(client)
                    ecs_ok = self._delete_ecs_stream(client)
                    leftovers = []
                    if not otel_ok:
                        leftovers.append(f"logs.otel.{self.ns}")
                    if not ecs_ok:
                        leftovers.append(f"logs.ecs.{self.ns}")
                    if leftovers:
                        step.status = "failed"
                        step.detail = f"Streams still present after retries: {', '.join(leftovers)}"
                    else:
                        step.status = "ok"
                        step.detail = f"Streams logs.otel.{self.ns} and logs.ecs.{self.ns} deleted"
                except Exception as exc:
                    step.status = "failed"
                    step.detail = str(exc)
                _notify(progress)

                # Step 9: Delete SLOs
                step = progress.steps[9]
                step.status = "running"
                _notify(progress)
                try:
                    deleted_slos = self._cleanup_slos(client)
                    step.status = "ok"
                    step.detail = f"Deleted {deleted_slos} SLOs"
                except Exception as exc:
                    step.status = "failed"
                    step.detail = str(exc)
                _notify(progress)

                # Step 10: Delete cases
                step = progress.steps[10]
                step.status = "running"
                _notify(progress)
                try:
                    deleted_cases = self._cleanup_cases(client, self.ns)
                    step.status = "ok"
                    step.detail = f"Deleted {deleted_cases} cases"
                except Exception as exc:
                    step.status = "failed"
                    step.detail = str(exc)
                _notify(progress)

                # Step 11: Delete scenario-named data views
                step = progress.steps[11]
                step.status = "running"
                _notify(progress)
                try:
                    deleted_views, remaining_views = self._cleanup_data_views(client)
                    if remaining_views > 0:
                        step.status = "failed"
                        step.detail = f"Deleted {deleted_views} data views — {remaining_views} still present after retries"
                    else:
                        step.status = "ok"
                        step.detail = f"Deleted {deleted_views} data views"
                except Exception as exc:
                    step.status = "failed"
                    step.detail = str(exc)
                _notify(progress)

        except Exception as exc:
            progress.error = str(exc)
            logger.exception("Teardown failed")

        progress.finished = True
        _notify(progress)
        return progress

    # ── Cases cleanup ─────────────────────────────────────────────────

    def _cleanup_cases(self, client: httpx.Client, ns: str) -> int:
        """Delete all Kibana cases tagged with the given namespace."""
        deleted = 0
        while True:
            resp = client.get(
                f"{self.kibana_url}/api/cases/_find",
                headers=_kibana_headers(self.api_key),
                params={"tags": ns, "owner": "observability", "perPage": 100, "page": 1},
            )
            if resp.status_code >= 300:
                break
            data = resp.json()
            cases = data.get("cases", [])
            if not cases:
                break
            ids = [c["id"] for c in cases if c.get("id")]
            if ids:
                # Kibana's query parser requires repeated keys to treat `ids`
                # as an array. A single ?ids=x becomes a string and fails
                # schema validation. Duplicate the list so even one ID is
                # sent as ?ids=x&ids=x, which parses as ['x', 'x']; Kibana
                # deduplicates internally and deletes the case once.
                params = [("ids", cid) for cid in (ids * 2 if len(ids) == 1 else ids)]
                logger.info("Deleting %d case(s): %s", len(ids), ids)
                r = client.delete(
                    f"{self.kibana_url}/api/cases",
                    headers=_kibana_headers(self.api_key),
                    params=params,
                )
                if r.status_code < 300:
                    deleted += len(ids)
                else:
                    logger.warning(
                        "Failed to delete cases (HTTP %s): %s", r.status_code, r.text[:300]
                    )
                    break  # avoid infinite loop if delete fails
        return deleted

    # ── Step implementations ───────────────────────────────────────────

    def _step(self, idx: int) -> DeployStep:
        return self.progress.steps[idx]

    def _check_connectivity(self, client: httpx.Client, notify: ProgressCallback):
        step = self._step(StepIdx.CONNECTIVITY_CHECK)
        step.status = "running"
        notify(self.progress)

        # Elasticsearch
        resp = client.get(f"{self.elastic_url}/", headers=_es_headers(self.api_key))
        if resp.status_code >= 300:
            step.status = "failed"
            step.detail = f"Elasticsearch unreachable (HTTP {resp.status_code})"
            raise RuntimeError(step.detail)

        # Kibana — also cache build_flavor and version for _is_serverless() /
        # _kibana_version_ge() used by later steps.
        resp = client.get(f"{self.kibana_url}/api/status", headers=_kibana_headers(self.api_key))
        if resp.status_code >= 300:
            step.detail = f"Kibana may be unavailable (HTTP {resp.status_code}), continuing..."
        else:
            try:
                v = resp.json().get("version", {})
                self._kibana_env = (
                    v.get("build_flavor", ""),
                    v.get("number", ""),
                )
            except Exception:
                pass
            step.detail = "ES + Kibana reachable"

        step.status = "ok"
        notify(self.progress)

    def _report_elastic_url_step(self, notify: ProgressCallback):
        step = self._step(StepIdx.ES_URL)
        step.status = "ok"
        step.detail = f"ES: {self.elastic_url}"
        notify(self.progress)

    def _cleanup_all_scenarios_step(self, client: httpx.Client, notify: ProgressCallback):
        """Deploy step: clean up current scenario artifacts before redeploying."""
        step = self._step(StepIdx.CLEANUP)
        step.status = "running"
        notify(self.progress)

        try:
            self._teardown_scenario(client)
            step.status = "ok"
            step.detail = "Previous deployment cleaned"
        except Exception as exc:
            step.status = "ok"  # non-fatal — continue deploying
            step.detail = f"Partial cleanup: {exc}"
            logger.warning("Cleanup error (non-fatal): %s", exc)
        notify(self.progress)


