"""Deploy step timings (#5161): every step reports how long it took, and deploy_all logs a summary."""

import logging
import time
from types import SimpleNamespace

import httpx

from elastic_config import deployer as deployer_mod
from elastic_config.deployer_base import DeployProgress, DeployStep, StepIdx

# deploy_all's step methods and the StepIdx each one reports on (None: reports on no step of its own).
_STEP_METHODS = {
    "_check_connectivity": StepIdx.CONNECTIVITY_CHECK,
    "_derive_otlp_step": StepIdx.OTLP_ENDPOINT,
    "_cleanup_all_scenarios_step": StepIdx.CLEANUP,
    "_configure_platform_settings": StepIdx.PLATFORM_SETTINGS,
    "_deploy_apm_rollup": StepIdx.APM_ROLLUP,
    "_setup_apm_anomaly_detection": None,
    "_deploy_workflows": StepIdx.WORKFLOWS,
    "_deploy_knowledge_base": StepIdx.KNOWLEDGE_BASE,
    "_deploy_tools": StepIdx.AI_TOOLS,
    "_deploy_agent": StepIdx.AI_AGENT,
    "_deploy_scenario_stream": StepIdx.STREAM_CREATE,
    "_deploy_knowledge_indicators": StepIdx.KNOWLEDGE_INDICATORS,
    "_deploy_significant_events": StepIdx.SIGNIFICANT_EVENTS,
    "_deploy_data_views": StepIdx.DATA_VIEWS,
    "_deploy_dashboard": StepIdx.DASHBOARDS,
    "_deploy_alerting": StepIdx.ALERT_RULES,
    "_deploy_ecs_log_backfill": StepIdx.ECS_LOG_BACKFILL,
    "_deploy_logs_ml_jobs": StepIdx.LOGS_ML_JOBS,
    "_deploy_slos": StepIdx.SLOS,
    "_install_integrations": StepIdx.INTEGRATIONS,
    "_create_ootb_package_templates": StepIdx.OOTB_ALERTS,
    "_finalize_apm_anomaly_detection": StepIdx.APM_ANOMALY,
}


def test_stamp_times_records_start_and_end():
    p = DeployProgress(steps=[DeployStep("a"), DeployStep("b"), DeployStep("c")])
    p.steps[0].status = "running"
    p.stamp_times(now=100.0)
    p.steps[0].status = "ok"
    p.steps[1].status = "skipped"     # pending to final with no running notification in between
    p.stamp_times(now=103.0)
    p.stamp_times(now=110.0)          # later notifications don't move recorded times

    d = p.to_dict()
    assert [s["duration_s"] for s in d["steps"]] == [3.0, 0.0, None]
    assert d["steps"][0]["started_at"] == 100.0
    assert d["duration_s"] is None    # the deploy itself has no start or end yet


def test_deploy_all_reports_step_durations_and_logs_summary(monkeypatch, caplog):
    real_client = httpx.Client
    monkeypatch.setattr(
        deployer_mod.httpx, "Client",
        lambda **kw: real_client(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={}))),
    )
    dep = deployer_mod.ScenarioDeployer(
        SimpleNamespace(namespace="demo"), "https://es.example", "https://kb.example", "key",
    )

    def make_stub(idx):
        def stub(*args):
            notify = args[-1]
            if idx is None:
                return
            step = dep.progress.steps[idx]
            step.status = "running"
            notify(dep.progress)
            time.sleep(0.01)
            step.status = "ok"
            notify(dep.progress)
        return stub

    for name, idx in _STEP_METHODS.items():
        monkeypatch.setattr(dep, name, make_stub(idx))
    monkeypatch.setattr(dep, "_schedule_slo_refresh", lambda: None)

    snapshots = []
    with caplog.at_level(logging.INFO, logger="deployer"):
        progress = dep.deploy_all(callback=lambda p: snapshots.append(p.to_dict()))

    assert progress.error == ""
    final = snapshots[-1]
    assert final["finished"] is True
    assert final["duration_s"] is not None and final["duration_s"] > 0
    for idx in _STEP_METHODS.values():
        if idx is not None:
            assert final["steps"][idx]["duration_s"] >= 0.0, final["steps"][idx]["name"]
    summary = [r.getMessage() for r in caplog.records if r.getMessage().startswith("Deploy timings: ")]
    assert len(summary) == 1
    assert "integrations=" in summary[0] and "total=" in summary[0]


# ── Deploy phases (#5161) ────────────────────────────────────────────────────

_PHASE_A = ["_check_connectivity", "_derive_otlp_step", "_cleanup_all_scenarios_step",
            "_configure_platform_settings", "_deploy_scenario_stream", "_deploy_data_views",
            "_deploy_dashboard"]
_PHASE_B = ["_deploy_workflows", "_deploy_knowledge_base", "_deploy_tools", "_deploy_agent",
            "_deploy_knowledge_indicators", "_deploy_significant_events", "_deploy_alerting"]
_PHASE_C = ["_deploy_apm_rollup", "_setup_apm_anomaly_detection", "_deploy_ecs_log_backfill",
            "_deploy_logs_ml_jobs", "_deploy_slos", "_install_integrations",
            "_create_ootb_package_templates", "_finalize_apm_anomaly_detection"]


def _phase_recording_deployer(monkeypatch, serverless=False):
    """A deployer whose step methods only record the call order and the phases at each call."""
    real_client = httpx.Client
    monkeypatch.setattr(
        deployer_mod.httpx, "Client",
        lambda **kw: real_client(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={}))),
    )
    dep = deployer_mod.ScenarioDeployer(
        SimpleNamespace(namespace="demo"), "https://es.example", "https://kb.example", "key",
    )
    calls = []
    for name in _PHASE_A + _PHASE_B + _PHASE_C + ["_ensure_source_serverless", "_start_nightshift_onboarding"]:
        monkeypatch.setattr(
            dep, name, lambda *a, _n=name: calls.append((_n, dict(dep.progress.phases))),
        )
    monkeypatch.setattr(dep, "_schedule_slo_refresh", lambda: calls.append(("_schedule_slo_refresh", None)))
    monkeypatch.setattr(dep, "_is_serverless", lambda: serverless)
    return dep, calls


def test_deploy_all_runs_phases_in_order_and_reports_each(monkeypatch):
    dep, calls = _phase_recording_deployer(monkeypatch)
    snapshots = []
    dep.deploy_all(callback=lambda p: snapshots.append(p.to_dict()))

    order = [n for n, _ in calls]
    assert order == _PHASE_A + _PHASE_B + _PHASE_C + ["_schedule_slo_refresh"]
    phases = dict(calls)
    for name in _PHASE_A:
        assert phases[name] == {"dashboard": False, "investigation": False}, name
    for name in _PHASE_B:
        assert phases[name] == {"dashboard": True, "investigation": False}, name
    for name in _PHASE_C:
        assert phases[name] == {"dashboard": True, "investigation": True}, name

    # Each phase is reported before the deploy finishes, and finished comes last.
    seen = [(s["phases"]["dashboard"], s["phases"]["investigation"], s["finished"]) for s in snapshots]
    assert (True, False, False) in seen
    assert (True, True, False) in seen
    assert seen[-1] == (True, True, True)


def test_deploy_all_finishes_nightshift_onboarding_in_phase_a_on_serverless(monkeypatch):
    # Challenge 1 opens Nightshift: its onboarding must be past Add data when the dashboard phase is done.
    dep, calls = _phase_recording_deployer(monkeypatch, serverless=True)
    dep.deploy_all()
    order = [n for n, _ in calls]
    i = order.index("_ensure_source_serverless")
    assert order[i - 1] == _PHASE_A[-1]
    assert order[i + 1] == "_start_nightshift_onboarding"
    assert order[i + 2] == _PHASE_B[0]
    assert dict(calls)["_start_nightshift_onboarding"] == {"dashboard": False, "investigation": False}


def test_deploy_all_skips_nightshift_onboarding_off_serverless(monkeypatch):
    dep, calls = _phase_recording_deployer(monkeypatch, serverless=False)
    dep.deploy_all()
    names = [n for n, _ in calls]
    assert "_start_nightshift_onboarding" not in names and "_ensure_source_serverless" not in names


def test_step_list_matches_step_idx():
    dep = deployer_mod.ScenarioDeployer(
        SimpleNamespace(namespace="demo"), "https://es.example", "https://kb.example", "key",
    )
    names = {
        StepIdx.STREAM_CREATE: "Create scenario stream",
        StepIdx.DATA_VIEWS: "Create data views",
        StepIdx.DASHBOARDS: "Import Kibana dashboards",
        StepIdx.WORKFLOWS: "Deploy workflows",
        StepIdx.ALERT_RULES: "Create alert rules",
        StepIdx.APM_ROLLUP: "Generate APM rollup data",
        StepIdx.APM_ANOMALY: "Enable APM anomaly detection",
        StepIdx.OOTB_ALERTS: "Create OOTB alerts, SLOs and ML jobs",
    }
    import inspect
    src = inspect.getsource(deployer_mod.ScenarioDeployer.deploy_all)
    listed = [line.split('DeployStep("')[1].split('"')[0] for line in src.splitlines() if 'DeployStep("' in line]
    assert len(listed) == len(StepIdx)
    for idx, name in names.items():
        assert listed[idx] == name, (idx, listed[idx])


# ── Data views wait for their indices ────────────────────────────────────────

def _views_deployer(resolve_answers):
    """Deployer whose _resolve/index answers come from resolve_answers (one per call, last repeats)."""
    dep = deployer_mod.ScenarioDeployer(
        SimpleNamespace(namespace="demo"), "https://es.example", "https://kb.example", "key",
    )
    answers = list(resolve_answers)

    def handler(request):
        if "/_resolve/index/" in request.url.path:
            body = answers.pop(0) if len(answers) > 1 else answers[0]
            return httpx.Response(200, json=body)
        return httpx.Response(200, json={})
    return dep, httpx.Client(transport=httpx.MockTransport(handler))


def test_view_pattern_has_data():
    empty = {"indices": [], "aliases": [], "data_streams": []}
    dep, client = _views_deployer([empty])
    assert dep._view_pattern_has_data(client, "traces-*") is False
    dep, client = _views_deployer([{"indices": [], "aliases": [], "data_streams": [{"name": "traces-x"}]}])
    assert dep._view_pattern_has_data(client, "traces-*") is True
    dep, client = _views_deployer([{}])   # not a resolve answer: never hold up the deploy
    assert dep._view_pattern_has_data(client, "traces-*") is True


def test_wait_for_view_indices_polls_until_data_then_stops(monkeypatch):
    from elastic_config import deployer_views
    sleeps = []
    monkeypatch.setattr(deployer_views.time, "sleep", lambda s: sleeps.append(s))
    empty = {"indices": [], "aliases": [], "data_streams": []}
    full = {"indices": [], "aliases": [], "data_streams": [{"name": "x"}]}
    dep, client = _views_deployer([empty, empty, full])
    step = DeployStep("Create data views")
    views = [{"data_view": {"id": "traces.otel.demo", "title": "traces-*"}},
             # Not used by the dashboard: never waited for (the ECS view only gets data in phase C).
             {"data_view": {"id": "logs.ecs.demo", "title": "logs.ecs.demo,logs.ecs.demo.*"}},
             {"data_view": {"id": "metrics-hostmetricsreceiver.otel-*", "title": "metrics-hostmetricsreceiver.otel-*",
                            "allowNoIndex": True}}]
    dep._wait_for_view_indices(client, views, step, lambda p: None)
    assert len(sleeps) == 2   # traces-* was empty twice, then had data


def test_wait_for_view_indices_gives_up_after_cap(monkeypatch):
    from elastic_config import deployer_views
    clock = [0.0]
    monkeypatch.setattr(deployer_views.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(deployer_views.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))
    dep, client = _views_deployer([{"indices": [], "aliases": [], "data_streams": []}])
    step = DeployStep("Create data views")
    dep._wait_for_view_indices(client, [{"data_view": {"id": "traces.otel.demo", "title": "traces-*"}}], step,
                               lambda p: None)
    assert clock[0] >= deployer_views._VIEW_INDEX_WAIT_S
