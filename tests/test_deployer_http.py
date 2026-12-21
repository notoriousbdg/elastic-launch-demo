"""Deployer HTTP goes through the shared helpers, not inline clients."""

import json
import threading

import httpx

from elastic_config.deployer_kb import KbMixin
from elastic_config.deployer_skills import SkillsMixin


class _Step:
    def __init__(self):
        self.status = ""
        self.detail = ""
        self.items_done = 0
        self.items_total = 0


class _Scenario:
    namespace = "demo"
    scenario_name = "Demo Corp"
    builtin_skill_names: list[str] = []
    skill_definitions = [
        {"id": "demo-skill", "name": "Demo", "description": "d", "content": "c"},
    ]
    tool_definitions: list[dict] = []
    channel_registry = {
        1: {
            "name": "Latency",
            "error_type": "Timeout",
            "subsystem": "edge",
            "affected_services": ["api"],
            "cascade_services": [],
            "description": "slow",
            "remediation_action": "restart_edge",
        },
    }

    def prefixed_tool_id(self, name: str) -> str:
        return f"demo.{name}"

    def fault_param_ranges(self, channel: int) -> dict[str, str]:
        return {}

    def rca_clue_ranges(self, channel: int, service_name: str) -> dict[str, str]:
        return {"edge.queue_depth": "40–60"} if service_name == "api" else {}

    def get_correlation_attribute(self, channel: int, is_error: bool, rng) -> dict:
        return {"runtime.pool": "small"} if rng.random() < 0.9 else {}


def _handler(seen: list[httpx.Request], lock: threading.Lock):
    def handle(request: httpx.Request) -> httpx.Response:
        with lock:
            seen.append(request)
            same = [
                item for item in seen
                if item.method == request.method and item.url.path == request.url.path
            ]
            nth = len(same)
        if request.url.path == "/api/agent_builder/skills" and request.method == "POST" and nth == 1:
            return httpx.Response(503, text="starting")
        if request.url.path == "/_bulk" and nth == 1:
            return httpx.Response(503, text="busy")
        if request.url.path == "/_bulk":
            return httpx.Response(
                200,
                json={"errors": False, "items": [{"index": {"status": 201}}]},
            )
        if request.url.path == "/api/agent_builder/skills" and request.method == "GET":
            return httpx.Response(200, json={"data": []})
        return httpx.Response(200, json={})

    return handle


def test_skill_create_retries_with_kibana_headers(monkeypatch):
    seen: list[httpx.Request] = []
    monkeypatch.setattr("elastic_config.deployer_base.time.sleep", lambda *_a, **_k: None)
    host = SkillsMixin()
    host.api_key = "skill-key"
    host.kibana_url = "http://kibana.test"
    host.scenario = _Scenario()
    host.progress = object()
    host._created_skill_ids = []
    host._created_tool_ids = set()
    host._step = lambda _idx: _Step()

    transport = httpx.MockTransport(_handler(seen, threading.Lock()))
    with httpx.Client(transport=transport) as client:
        host._deploy_skills(client, lambda _progress: None)

    posts = [
        req for req in seen
        if req.method == "POST" and req.url.path == "/api/agent_builder/skills"
    ]
    assert len(posts) == 2
    for req in posts:
        assert req.headers["authorization"] == "ApiKey skill-key"
        assert req.headers["kbn-xsrf"] == "true"
        assert req.headers["content-type"].startswith("application/json")
    assert host._created_skill_ids == ["demo-skill"]


def test_knowledge_base_bulk_retries_with_es_headers(monkeypatch):
    seen: list[httpx.Request] = []
    lock = threading.Lock()
    handle = _handler(seen, lock)
    monkeypatch.setattr("elastic_config.deployer_base.time.sleep", lambda *_a, **_k: None)

    real_client = httpx.Client

    def client_factory(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(handle)
        return real_client(*args, **kwargs)

    monkeypatch.setattr("elastic_config.deployer_base.httpx.Client", client_factory)

    step = _Step()
    host = KbMixin()
    host.ns = "demo"
    host.elastic_url = "http://es.test"
    host.api_key = "kb-key"
    host.scenario = _Scenario()
    host.progress = object()
    host._stream_name = "logs.otel.demo"
    host._step = lambda _idx: step
    host._is_serverless = lambda: False

    with real_client(transport=httpx.MockTransport(handle)) as client:
        host._deploy_knowledge_base(client, lambda _progress: None)

    puts = [req for req in seen if req.method == "PUT"]
    bulks = [req for req in seen if req.url.path == "/_bulk"]
    assert puts and puts[0].headers["authorization"] == "ApiKey kb-key"
    assert puts[0].headers["content-type"].startswith("application/json")
    assert len(bulks) == 2
    assert bulks[0].url.params["refresh"] == "true"
    assert bulks[-1].headers["authorization"] == "ApiKey kb-key"
    assert bulks[-1].headers["content-type"].startswith("application/x-ndjson")
    assert b'"_id": "ch01-timeout"' in bulks[-1].content
    assert step.status == "ok"
    assert step.items_done == 1


_WIKI = "/internal/nightshift/wiki/pages"
_REAL_CLIENT = httpx.Client


def _wiki_host(monkeypatch, seen, existing_version=None, write_status=200, serverless=True):
    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == "/_bulk":
            return httpx.Response(
                200, json={"errors": False, "items": [{"index": {"status": 201}}]},
            )
        if request.url.path.startswith(f"{_WIKI}/") and request.method == "GET":
            if existing_version is None:
                return httpx.Response(404, json={})
            return httpx.Response(200, json={"page": {"version": existing_version}})
        if request.url.path == _WIKI:
            return httpx.Response(write_status, json={})
        return httpx.Response(200, json={})

    monkeypatch.setattr("elastic_config.deployer_base.time.sleep", lambda *_a, **_k: None)

    def client_factory(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(handle)
        return _REAL_CLIENT(*args, **kwargs)

    monkeypatch.setattr("elastic_config.deployer_base.httpx.Client", client_factory)

    step = _Step()
    host = KbMixin()
    host.ns = "demo"
    host.elastic_url = "http://es.test"
    host.kibana_url = "http://kibana.test"
    host.api_key = "kb-key"
    host.scenario = _Scenario()
    host.progress = object()
    host._stream_name = "logs.otel.demo"
    host._step = lambda _idx: step
    host._is_serverless = lambda: serverless
    return host, step, httpx.MockTransport(handle)


def test_serverless_kb_also_writes_wiki_runbook(monkeypatch):
    seen: list[httpx.Request] = []
    host, step, transport = _wiki_host(monkeypatch, seen)
    with _REAL_CLIENT(transport=transport) as client:
        host._deploy_knowledge_base(client, lambda _progress: None)

    gets = [r for r in seen if r.method == "GET" and r.url.path.startswith(_WIKI)]
    posts = [r for r in seen if r.method == "POST" and r.url.path == _WIKI]
    assert gets[0].url.path == f"{_WIKI}/wiki_runbook_demo-ch01-timeout"
    assert len(posts) == 1
    assert posts[0].headers["x-elastic-internal-origin"] == "kibana"
    body = json.loads(posts[0].content)
    assert body["entity_type"] == "runbook"
    assert body["slug"] == "demo-ch01-timeout"
    assert body["status"] == "established"
    assert "version" not in body
    assert "`Timeout`" in body["content"] and "restart_edge" in body["content"]
    # no Agent Builder tool ids (demo.<tool>) or skill names
    assert "demo.search" not in body["content"] and "demo.remediation" not in body["content"]
    assert "remediation-guide" not in body["content"]
    assert "`attributes.edge.queue_depth` (40–60)" in body["content"]
    assert "`attributes.runtime.pool` = `small`" in body["content"]
    assert step.status == "ok"
    assert "1/1 Wiki runbooks" in step.detail


def test_wiki_runbook_updates_existing_page_with_version(monkeypatch):
    seen: list[httpx.Request] = []
    host, _step, transport = _wiki_host(monkeypatch, seen, existing_version="WzEsMV0=")
    with _REAL_CLIENT(transport=transport) as client:
        host._deploy_knowledge_base(client, lambda _progress: None)

    puts = [r for r in seen if r.method == "PUT" and r.url.path == _WIKI]
    assert len(puts) == 1
    assert json.loads(puts[0].content)["version"] == "WzEsMV0="
    assert not [r for r in seen if r.method == "POST" and r.url.path == _WIKI]


def test_wiki_failure_fails_kb_step(monkeypatch):
    seen: list[httpx.Request] = []
    host, step, transport = _wiki_host(monkeypatch, seen, write_status=500)
    with _REAL_CLIENT(transport=transport) as client:
        host._deploy_knowledge_base(client, lambda _progress: None)

    assert step.status == "failed"
    assert "0/1 Wiki runbooks" in step.detail


def test_non_serverless_kb_skips_wiki(monkeypatch):
    seen: list[httpx.Request] = []
    host, step, transport = _wiki_host(monkeypatch, seen, serverless=False)
    with _REAL_CLIENT(transport=transport) as client:
        host._deploy_knowledge_base(client, lambda _progress: None)

    assert not [r for r in seen if r.url.path.startswith(_WIKI)]
    assert "Wiki" not in step.detail


def test_wiki_cleanup_deletes_each_channel_page(monkeypatch):
    seen: list[httpx.Request] = []
    host, _step, transport = _wiki_host(monkeypatch, seen, existing_version="7:1")
    with _REAL_CLIENT(transport=transport) as client:
        assert host._cleanup_wiki_runbooks(client) == 1

    deletes = [r for r in seen if r.method == "DELETE"]
    assert [r.url.path for r in deletes] == [f"{_WIKI}/wiki_runbook_demo-ch01-timeout"]
    assert deletes[0].url.params["version"] == "7:1"


def test_wiki_cleanup_skips_missing_pages(monkeypatch):
    seen: list[httpx.Request] = []
    host, _step, transport = _wiki_host(monkeypatch, seen)
    with _REAL_CLIENT(transport=transport) as client:
        assert host._cleanup_wiki_runbooks(client) == 0

    assert not [r for r in seen if r.method == "DELETE"]


# ── [serverless] the demo's old sandbox connector + custom context ──────────

from elastic_config.deployer_platform import PlatformMixin  # noqa: E402


def _old_connector_host(seen, *, old_exists=True, local_es=True, assigned=None):
    """Kibana with the demo's old sandbox connector (or not) and Local Elasticsearch (or not)."""
    old = PlatformMixin._OLD_SANDBOX_CONNECTOR_ID
    old_url = f"/api/actions/connector/{old}"
    agent = f"/api/agent_builder/agents/{PlatformMixin._NIGHTSHIFT_AGENT_ID}"
    assigned = ["local-es", old] if assigned is None else list(assigned)

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        path = request.url.path
        if path == old_url and request.method == "GET":
            return httpx.Response(200 if old_exists else 404, json={})
        if path == "/api/actions/connectors":
            return httpx.Response(200, json=[_LOCAL_ES] if local_es else [])
        if path == agent and request.method == "GET":
            return httpx.Response(200, json={"configuration": {"connector_ids": assigned}})
        return httpx.Response(200, json={})

    host = PlatformMixin()
    host.kibana_url = "http://kibana.test"
    host.api_key = "plat-key"
    return host, httpx.MockTransport(handle), old_url


def test_old_sandbox_connector_unassigned_and_deleted():
    seen: list[httpx.Request] = []
    host, transport, old_url = _old_connector_host(seen)
    with httpx.Client(transport=transport) as client:
        host._remove_own_sandbox_connector(client)
    [put] = [r for r in seen if r.method == "PUT"]
    assert json.loads(put.content) == {"configuration": {"connector_ids": ["local-es"]}}
    assert [r.url.path for r in seen if r.method == "DELETE"] == [old_url]


def test_old_sandbox_connector_kept_without_local_es():
    # Never leave the investigation agent without a connector.
    seen: list[httpx.Request] = []
    host, transport, _old_url = _old_connector_host(seen, local_es=False)
    with httpx.Client(transport=transport) as client:
        host._remove_own_sandbox_connector(client)
    assert not [r for r in seen if r.method in ("PUT", "DELETE")]


def test_no_old_sandbox_connector_is_a_no_op():
    seen: list[httpx.Request] = []
    host, transport, old_url = _old_connector_host(seen, old_exists=False)
    with httpx.Client(transport=transport) as client:
        host._remove_own_sandbox_connector(client)
    assert [(r.method, r.url.path) for r in seen] == [("GET", old_url)]


def test_unassigned_old_sandbox_connector_is_just_deleted():
    seen: list[httpx.Request] = []
    host, transport, old_url = _old_connector_host(seen, assigned=["local-es"])
    with httpx.Client(transport=transport) as client:
        host._remove_own_sandbox_connector(client)
    assert not [r for r in seen if r.method == "PUT"]
    assert [r.url.path for r in seen if r.method == "DELETE"] == [old_url]


def test_no_own_sandbox_connector_is_created(monkeypatch):
    # The deploy path never writes a connector: only onboarding enable does.
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _enable_host(seen)
    with httpx.Client(transport=transport) as client:
        host._enable_nightshift_serverless(client, [], [])
        host._remove_own_sandbox_connector(client)
    assert not [r for r in seen if r.method in ("POST", "PUT")
                and r.url.path.startswith("/api/actions/connector")]


def _context_host(monkeypatch, snippets):
    state = {"snippets": list(snippets)}
    puts: list[dict] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/internal/nightshift/custom_context":
            if request.method == "PUT":
                body = json.loads(request.content)
                puts.append(body)
                state["snippets"] = body["snippets"]
            return httpx.Response(200, json={"snippets": state["snippets"]})
        return httpx.Response(200, json={})

    monkeypatch.setattr("elastic_config.deployer_base.time.sleep", lambda *_a, **_k: None)
    host = KbMixin()
    host.ns = "demo"
    host.kibana_url = "http://kibana.test"
    host.api_key = "kb-key"
    host.scenario = _Scenario()
    host._stream_name = "logs.otel.demo"
    return host, httpx.MockTransport(handle), state, puts


def test_nightshift_context_keeps_other_snippets_and_replaces_ours(monkeypatch):
    other = [{"text": "Hand-written note"}, {"text": "[launch-next:other] Other scenario"}]
    host, transport, state, _puts = _context_host(
        monkeypatch, other + [{"text": "[launch-next:demo] old"}],
    )
    with _REAL_CLIENT(transport=transport) as client:
        assert host._set_nightshift_context(client, host._nightshift_context_text())
        assert host._set_nightshift_context(client, host._nightshift_context_text())

    texts = [s["text"] for s in state["snippets"]]
    assert texts[:2] == ["Hand-written note", "[launch-next:other] Other scenario"]
    ours = [t for t in texts if t.startswith("[launch-next:demo]")]
    assert len(ours) == 1
    assert "logs.otel.demo" in ours[0] and "Timeout" in ours[0]


def test_nightshift_context_teardown_removes_only_ours(monkeypatch):
    host, transport, state, _puts = _context_host(
        monkeypatch, [{"text": "[launch-next:other] x"}, {"text": "[launch-next:demo] y"}],
    )
    with _REAL_CLIENT(transport=transport) as client:
        assert host._set_nightshift_context(client, None)
    assert state["snippets"] == [{"text": "[launch-next:other] x"}]


_LOCAL_ES = {"id": "local-es", "name": "Local Elasticsearch", "connector_type_id": ".elasticsearch"}


def _enable_host(seen, *, status=None, accounts=(), connectors=None, connector_on_admin_enable=False):
    """`connectors` is the connector list Kibana returns (default: has Local Elasticsearch).
    With `connector_on_admin_enable`, a basic-auth onboarding enable adds the connector,
    as Kibana does for a user caller."""
    status = status or {"serviceAccountsEnabled": True, "installed": True, "enabled": False, "bound": False}
    listed = [_LOCAL_ES] if connectors is None else list(connectors)

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        path = request.url.path
        if path == PlatformMixin._NIGHTSHIFT_SA_STATUS_PATH:
            return httpx.Response(200, json=status)
        if path == "/api/actions/connectors":
            return httpx.Response(200, json=listed)
        if (path == PlatformMixin._ONBOARDING_ENABLE_PATH and connector_on_admin_enable
                and request.headers.get("authorization", "").startswith("Basic ")):
            listed.append(_LOCAL_ES)
        if path == PlatformMixin._SERVICE_ACCOUNT_PATH and request.method == "GET":
            return httpx.Response(200, json={"serviceAccounts": list(accounts)})
        if path == PlatformMixin._SERVICE_ACCOUNT_PATH and request.method == "POST":
            name = json.loads(request.content)["name"]
            return httpx.Response(200, json={"id": f"id-{name}"})
        return httpx.Response(200, json={})

    host = PlatformMixin()
    host.kibana_url = "http://kibana.test"
    host.api_key = "plat-key"
    return host, httpx.MockTransport(handle)


def test_enable_nightshift_creates_accounts_and_binds_them():
    seen: list[httpx.Request] = []
    host, transport = _enable_host(seen)
    configured: list[str] = []
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._enable_nightshift_serverless(client, configured, errors)

    created = [json.loads(r.content) for r in seen
               if r.method == "POST" and r.url.path == PlatformMixin._SERVICE_ACCOUNT_PATH]
    assert [(c["name"], c["roles"]) for c in created] == [
        ("nightshift_agent", ["_nightshift_agent"]),
        ("nightshift_automations", ["_nightshift_automations"]),
    ]
    [enable] = [r for r in seen if r.url.path.endswith("/service_account/_enable")]
    assert json.loads(enable.content) == {"serviceAccountIds": {
        "agent": "id-nightshift_agent", "automations": "id-nightshift_automations",
    }}
    assert [r for r in seen if r.url.path == "/internal/nightshift/onboarding/enable"]
    assert configured == ["Nightshift enabled"] and errors == []


def test_enable_nightshift_reuses_existing_accounts():
    seen: list[httpx.Request] = []
    existing = [{"id": "sa-agent", "name": "nightshift_agent", "roles": ["_nightshift_agent"],
                 "enabled": True, "assumable": True}]
    host, transport = _enable_host(seen, accounts=existing)
    with httpx.Client(transport=transport) as client:
        host._enable_nightshift_serverless(client, [], [])
    created = [json.loads(r.content)["name"] for r in seen
               if r.method == "POST" and r.url.path == PlatformMixin._SERVICE_ACCOUNT_PATH]
    assert created == ["nightshift_automations"]
    [enable] = [r for r in seen if r.url.path.endswith("/service_account/_enable")]
    assert json.loads(enable.content)["serviceAccountIds"]["agent"] == "sa-agent"


def test_enable_nightshift_waits_for_the_agent_to_register(monkeypatch):
    # A new project answers _enable with 500 "Agent ... not found" until Kibana has
    # registered the investigation agent (seen on Instruqt, 2026-12-01).
    monkeypatch.setattr("elastic_config.deployer_base.time.sleep", lambda *_a, **_k: None)
    monkeypatch.setattr("elastic_config.deployer_platform.time.sleep", lambda *_a, **_k: None)
    seen: list[httpx.Request] = []
    host, inner = _enable_host(seen)
    not_found = {"statusCode": 500, "message": "Agent nightshift.investigation not found"}
    rejections = {"left": 6}   # more than one _retry_http round (4 attempts)

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/service_account/_enable") and rejections["left"]:
            rejections["left"] -= 1
            seen.append(request)
            return httpx.Response(500, json=not_found)
        return inner.handle_request(request)

    configured: list[str] = []
    errors: list[str] = []
    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        host._enable_nightshift_serverless(client, configured, errors)
    assert len([r for r in seen if r.url.path.endswith("/service_account/_enable")]) == 7
    assert configured == ["Nightshift enabled"] and errors == []


def test_enable_nightshift_gives_up_on_other_server_errors(monkeypatch):
    monkeypatch.setattr("elastic_config.deployer_base.time.sleep", lambda *_a, **_k: None)
    monkeypatch.setattr("elastic_config.deployer_platform.time.sleep", lambda *_a, **_k: None)
    seen: list[httpx.Request] = []
    host, inner = _enable_host(seen)

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/service_account/_enable"):
            seen.append(request)
            return httpx.Response(500, json={"message": "boom"})
        return inner.handle_request(request)

    errors: list[str] = []
    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        host._enable_nightshift_serverless(client, [], errors)
    assert len([r for r in seen if r.url.path.endswith("/service_account/_enable")]) == 4
    assert errors and "HTTP 500" in errors[0]


def test_enable_nightshift_skips_when_already_enabled():
    seen: list[httpx.Request] = []
    host, transport = _enable_host(seen, status={
        "serviceAccountsEnabled": True, "installed": True, "enabled": True, "bound": True,
    })
    configured: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._enable_nightshift_serverless(client, configured, [])
    assert [r.url.path for r in seen] == [PlatformMixin._NIGHTSHIFT_SA_STATUS_PATH, "/api/actions/connectors"]
    assert configured == []
    assert configured == []


def test_enable_nightshift_uiam_refusal_is_pending_not_an_error():
    seen: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == PlatformMixin._NIGHTSHIFT_SA_STATUS_PATH:
            return httpx.Response(200, json={"serviceAccountsEnabled": True, "installed": False})
        if request.url.path == PlatformMixin._SERVICE_ACCOUNT_PATH and request.method == "GET":
            return httpx.Response(200, json={"serviceAccounts": []})
        if request.url.path == PlatformMixin._SERVICE_ACCOUNT_PATH:
            return httpx.Response(400, json={"message": "Provided credential is not compatible with UIAM"})
        return httpx.Response(200, json={})

    host = PlatformMixin()
    host.kibana_url = "http://kibana.test"
    host.api_key = "plat-key"
    errors: list[str] = []
    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        host._enable_nightshift_serverless(client, [], errors)
    assert errors == []
    assert not [r for r in seen if r.url.path.endswith("/_enable")]


# ── [serverless] Nightshift onboarding: the Add data "Proceed" ────────────────

def _onboarding_host(seen, *, state, status=200):
    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == PlatformMixin._NIGHTSHIFT_ONBOARDING_PATH:
            return httpx.Response(status, json=state)
        return httpx.Response(200, json={"execution_id": "exec-1"})

    host = PlatformMixin()
    host.kibana_url = "http://kibana.test"
    host.api_key = "plat-key"
    return host, httpx.MockTransport(handle)


def _suggestion_posts(seen):
    return [r for r in seen
            if r.method == "POST" and r.url.path == "/internal/nightshift/onboarding/suggestions"]


def test_onboarding_starts_suggestions_once_enabled():
    seen: list[httpx.Request] = []
    host, transport = _onboarding_host(seen, state={"agent_installed": True})
    with httpx.Client(transport=transport) as client:
        host._start_nightshift_onboarding(client)
    [post] = _suggestion_posts(seen)
    assert post.headers["x-elastic-internal-origin"] == "kibana"


def test_onboarding_never_starts_a_second_run():
    seen: list[httpx.Request] = []
    host, transport = _onboarding_host(
        seen, state={"agent_installed": True, "execution": {"execution_id": "e", "status": "running"}},
    )
    with httpx.Client(transport=transport) as client:
        host._start_nightshift_onboarding(client)
    assert _suggestion_posts(seen) == []


def test_onboarding_waits_for_nightshift_to_be_enabled():
    seen: list[httpx.Request] = []
    host, transport = _onboarding_host(seen, state={"agent_installed": False})
    with httpx.Client(transport=transport) as client:
        host._start_nightshift_onboarding(client)
    assert _suggestion_posts(seen) == []


def test_onboarding_skips_builds_without_it():
    seen: list[httpx.Request] = []
    host, transport = _onboarding_host(seen, state={}, status=404)
    with httpx.Client(transport=transport) as client:
        host._start_nightshift_onboarding(client)
    assert _suggestion_posts(seen) == []


# ── Local Elasticsearch connector (elastic/pk-edu-tools#251) ────────────────
# Kibana creates the connector's ES API key as the caller; an API-key caller is refused
# and Kibana still answers 200, so enable runs as the admin and the connector is checked.

_ENABLED = {"serviceAccountsEnabled": True, "installed": True, "enabled": True, "bound": True}


def _admin_env(monkeypatch, on=True):
    if on:
        monkeypatch.setenv("ELASTICSEARCH_USERNAME", "admin")
        monkeypatch.setenv("ELASTICSEARCH_PASSWORD", "s3cret")
    else:
        monkeypatch.delenv("ELASTICSEARCH_USERNAME", raising=False)
        monkeypatch.delenv("ELASTICSEARCH_PASSWORD", raising=False)


def _onboarding(seen):
    return [r for r in seen if r.url.path == PlatformMixin._ONBOARDING_ENABLE_PATH]


def test_enable_nightshift_onboards_as_the_admin(monkeypatch):
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _enable_host(seen)
    configured: list[str] = []
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._enable_nightshift_serverless(client, configured, errors)
    [bind] = [r for r in seen if r.url.path.endswith("/service_account/_enable")]
    assert bind.headers["authorization"] == "ApiKey plat-key"
    [onboard] = _onboarding(seen)
    assert onboard.headers["authorization"].startswith("Basic ")
    assert onboard.headers["kbn-xsrf"] == "true"
    assert configured == ["Nightshift enabled"] and errors == []


def test_enable_nightshift_without_admin_reports_missing_connector(monkeypatch):
    _admin_env(monkeypatch, on=False)
    seen: list[httpx.Request] = []
    host, transport = _enable_host(seen, connectors=[])
    configured: list[str] = []
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._enable_nightshift_serverless(client, configured, errors)
    [onboard] = _onboarding(seen)
    assert onboard.headers["authorization"] == "ApiKey plat-key"
    assert configured == ["Nightshift enabled"]
    assert len(errors) == 1 and "local Elasticsearch connector missing" in errors[0]


def test_enable_nightshift_does_not_repeat_admin_enable(monkeypatch):
    # Enable as the admin answered 200 without a connector: running it again would
    # only add duplicates if it ever works, so it is reported instead.
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _enable_host(seen, connectors=[])
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._enable_nightshift_serverless(client, [], errors)
    assert len(_onboarding(seen)) == 1
    assert errors and "local Elasticsearch connector missing" in errors[0]


def test_already_enabled_with_api_key_is_repaired_as_the_admin(monkeypatch):
    # The Instruqt preset enables nightshift with an API key: enabled, but no connector.
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _enable_host(seen, status=_ENABLED, connectors=[], connector_on_admin_enable=True)
    configured: list[str] = []
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._enable_nightshift_serverless(client, configured, errors)
    [onboard] = _onboarding(seen)
    assert onboard.headers["authorization"].startswith("Basic ")
    assert not [r for r in seen if r.url.path.endswith("/service_account/_enable")]
    assert configured == ["Nightshift local Elasticsearch connector"] and errors == []


def test_already_enabled_repair_that_creates_nothing_is_an_error(monkeypatch):
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _enable_host(seen, status=_ENABLED, connectors=[])
    configured: list[str] = []
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._enable_nightshift_serverless(client, configured, errors)
    assert len(_onboarding(seen)) == 1
    assert configured == [] and errors and "missing" in errors[0]


def test_already_enabled_without_admin_reports_missing_connector(monkeypatch):
    _admin_env(monkeypatch, on=False)
    seen: list[httpx.Request] = []
    host, transport = _enable_host(seen, status=_ENABLED, connectors=[])
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._enable_nightshift_serverless(client, [], errors)
    assert not _onboarding(seen)
    assert errors and "ELASTICSEARCH_USERNAME" in errors[0]


def test_unreadable_connector_list_does_not_trigger_enable(monkeypatch):
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, inner = _enable_host(seen, status=_ENABLED, connectors=[])

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/actions/connectors":
            seen.append(request)
            return httpx.Response(403, json={})
        return inner.handle_request(request)

    errors: list[str] = []
    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        host._enable_nightshift_serverless(client, [], errors)
    assert not _onboarding(seen) and errors == []


def test_rejected_admin_falls_back_to_the_api_key(monkeypatch):
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, inner = _enable_host(seen, connectors=[])

    def handle(request: httpx.Request) -> httpx.Response:
        if (request.url.path == PlatformMixin._ONBOARDING_ENABLE_PATH
                and request.headers["authorization"].startswith("Basic ")):
            seen.append(request)
            return httpx.Response(401, json={})
        return inner.handle_request(request)

    configured: list[str] = []
    errors: list[str] = []
    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        host._enable_nightshift_serverless(client, configured, errors)
    assert [r.headers["authorization"].split()[0] for r in _onboarding(seen)] == ["Basic", "ApiKey"]
    assert configured == ["Nightshift enabled"]
    assert len(errors) == 1 and "local Elasticsearch connector missing" in errors[0]


# ── Widen the Local Elasticsearch key to wired streams and alert state ──────
# Kibana gives the key logs-*, which misses logs.otel.platform (TEMPORARY: drop that
# half once Kibana's fix ships), and nothing on the alerting v2 indices.

_ALERT_ENTRY = {"names": [".rule-events*", ".alert-actions*"],
                "privileges": ["read", "view_index_metadata"], "allow_restricted_indices": False}
_ALERT_NAMES = (".rule-events*", ".alert-actions*")

def _key_host(seen, *, names=("logs-*", "metrics-*", "traces-*"), owner="admin", put_status=200,
              descriptors=None):
    key = {
        "id": "key-1", "name": "nightshift-local-elasticsearch-local-es", "username": owner,
        "role_descriptors": descriptors or {"nightshift_local_read": {
            "cluster": [], "indices": [{"names": list(names),
                                        "privileges": ["read", "view_index_metadata"],
                                        "allow_restricted_indices": False}],
            "transient_metadata": {"enabled": True},
        }},
    }

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        path = request.url.path
        if path == "/api/actions/connectors":
            return httpx.Response(200, json=[_LOCAL_ES])
        if path == "/_security/api_key" and request.method == "GET":
            assert request.url.params["name"] == key["name"]
            return httpx.Response(200, json={"api_keys": [key]})
        if path == "/_security/api_key/key-1" and request.method == "PUT":
            return httpx.Response(put_status, json={"updated": put_status < 300})
        return httpx.Response(200, json={})

    host = PlatformMixin()
    host.kibana_url = "http://kibana.test"
    host.elastic_url = "https://es.test"
    host.api_key = "plat-key"
    return host, httpx.MockTransport(handle)


def _key_puts(seen):
    return [r for r in seen if r.method == "PUT" and r.url.path.startswith("/_security/api_key/")]


def test_local_es_key_widened_to_wired_streams_as_admin(monkeypatch):
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _key_host(seen)
    configured: list[str] = []
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._widen_local_es_key(client, configured, errors)
    [put] = _key_puts(seen)
    assert put.headers["authorization"].startswith("Basic ")
    role = json.loads(put.content)["role_descriptors"]["nightshift_local_read"]
    assert role["indices"][0]["names"] == ["logs*", "metrics-*", "traces-*"]
    assert role["indices"][0]["privileges"] == ["read", "view_index_metadata"]
    assert role["indices"][1] == _ALERT_ENTRY
    assert "transient_metadata" not in role
    assert configured == ["Nightshift local Elasticsearch key reads wired streams",
                          "Nightshift local Elasticsearch key reads alert state"] and errors == []


def test_local_es_key_already_wired_gets_only_alert_state(monkeypatch):
    # The deployments widened before alert state was added: logs* stays, one entry is added.
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _key_host(seen, names=("logs*", "metrics-*", "traces-*"))
    configured: list[str] = []
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._widen_local_es_key(client, configured, errors)
    [put] = _key_puts(seen)
    role = json.loads(put.content)["role_descriptors"]["nightshift_local_read"]
    assert role["indices"][0]["names"] == ["logs*", "metrics-*", "traces-*"]
    assert role["indices"][1] == _ALERT_ENTRY
    assert configured == ["Nightshift local Elasticsearch key reads alert state"] and errors == []


def test_local_es_key_adds_only_the_missing_alert_index(monkeypatch):
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _key_host(seen, names=("logs*", ".rule-events*"))
    with httpx.Client(transport=transport) as client:
        host._widen_local_es_key(client, [], [])
    [put] = _key_puts(seen)
    role = json.loads(put.content)["role_descriptors"]["nightshift_local_read"]
    assert role["indices"][1]["names"] == [".alert-actions*"]


def test_local_es_key_left_alone_once_it_reads_wired_streams(monkeypatch):
    # Kibana's fix (or an earlier deploy) already covers logs.otel.platform and alert state: no-op.
    _admin_env(monkeypatch)
    for names in (("logs*", "metrics-*", "traces-*", *_ALERT_NAMES),
                  ("logs-*", "logs.*", "metrics-*", ".rule-events", ".alert-actions*")):
        seen: list[httpx.Request] = []
        host, transport = _key_host(seen, names=names)
        configured: list[str] = []
        errors: list[str] = []
        with httpx.Client(transport=transport) as client:
            host._widen_local_es_key(client, configured, errors)
        assert not _key_puts(seen) and configured == [] and errors == []


def test_local_es_key_of_another_owner_is_reported_not_touched(monkeypatch):
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _key_host(seen, owner="_nightshift_service")
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._widen_local_es_key(client, [], errors)
    assert not _key_puts(seen)
    assert errors and "cannot read wired streams" in errors[0]
    assert "owned by '_nightshift_service', not the admin" in errors[0]


def test_local_es_key_of_another_owner_is_logged(monkeypatch, caplog):
    # Was silent: Instruqt's preset-made key failed every log query with nothing in the app log.
    _admin_env(monkeypatch)
    host, transport = _key_host([], owner="m55_service")
    with caplog.at_level("WARNING"), httpx.Client(transport=transport) as client:
        host._widen_local_es_key(client, [], [])
    assert any("can't be widened" in r.getMessage() and "m55_service" in r.getMessage()
               for r in caplog.records)


def test_local_es_key_unlistable_connectors_is_an_error(monkeypatch):
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, inner = _key_host(seen)

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/actions/connectors":
            return httpx.Response(403, json={})  # not retried
        return inner.handle_request(request)

    errors: list[str] = []
    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        host._widen_local_es_key(client, [], errors)
    assert not _key_puts(seen)
    assert errors == ["nightshift local Elasticsearch key not checked (could not list connectors)"]


def test_local_es_key_without_connector_is_logged_not_an_error(monkeypatch, caplog):
    # _ensure_local_es_connector reports the missing connector; this only says why nothing ran.
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, inner = _key_host(seen)

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/actions/connectors":
            return httpx.Response(200, json=[])
        return inner.handle_request(request)

    errors: list[str] = []
    with caplog.at_level("WARNING"), httpx.Client(transport=httpx.MockTransport(handle)) as client:
        host._widen_local_es_key(client, [], errors)
    assert errors == [] and not _key_puts(seen)
    assert any("No local Elasticsearch connector" in r.getMessage() for r in caplog.records)


def test_local_es_key_without_admin_is_reported_not_touched(monkeypatch):
    _admin_env(monkeypatch, on=False)
    seen: list[httpx.Request] = []
    host, transport = _key_host(seen)
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._widen_local_es_key(client, [], errors)
    assert not _key_puts(seen) and errors


def test_local_es_key_update_refused_is_an_error(monkeypatch):
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _key_host(seen, put_status=403)
    configured: list[str] = []
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._widen_local_es_key(client, configured, errors)
    assert configured == [] and errors == ["nightshift local Elasticsearch key (widen HTTP 403)"]


def test_local_es_key_widening_changes_only_the_logs_name(monkeypatch):
    # Kibana may add patterns, entries, roles or fields: all of it is sent back as is.
    _admin_env(monkeypatch)
    descriptors = {
        "nightshift_local_read": {
            "cluster": ["monitor"],
            "indices": [
                {"names": ["traces-*", "logs-*", "apm-*", "metrics-*"], "privileges": ["read"],
                 "allow_restricted_indices": False, "field_security": {"grant": ["*"]}},
                {"names": [".kibana-observability-ai-assistant-kb-*"], "privileges": ["read"]},
            ],
            "metadata": {"managed_by": "kibana"},
            "transient_metadata": {"enabled": True},
        },
        "nightshift_extra": {"cluster": [], "indices": [{"names": ["profiling-*"], "privileges": ["read"]}]},
    }
    seen: list[httpx.Request] = []
    host, transport = _key_host(seen, descriptors=descriptors)
    with httpx.Client(transport=transport) as client:
        host._widen_local_es_key(client, [], [])
    [put] = _key_puts(seen)
    sent = json.loads(put.content)["role_descriptors"]
    expected = json.loads(json.dumps(descriptors))
    del expected["nightshift_local_read"]["transient_metadata"]
    expected["nightshift_local_read"]["indices"][0]["names"] = ["traces-*", "logs*", "apm-*", "metrics-*"]
    expected["nightshift_local_read"]["indices"].append(_ALERT_ENTRY)
    assert sent == expected


def test_local_es_key_without_logs_pattern_is_not_updated(monkeypatch):
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _key_host(seen, names=("logs-generic-*", "metrics-*", *_ALERT_NAMES))
    configured: list[str] = []
    errors: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._widen_local_es_key(client, configured, errors)
    assert not _key_puts(seen) and configured == [] and errors == []


def test_local_es_key_without_logs_pattern_still_gets_alert_state(monkeypatch):
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _key_host(seen, names=("logs-generic-*", "metrics-*"))
    configured: list[str] = []
    with httpx.Client(transport=transport) as client:
        host._widen_local_es_key(client, configured, [])
    [put] = _key_puts(seen)
    role = json.loads(put.content)["role_descriptors"]["nightshift_local_read"]
    assert role["indices"][0]["names"] == ["logs-generic-*", "metrics-*"]
    assert role["indices"][1] == _ALERT_ENTRY
    assert configured == ["Nightshift local Elasticsearch key reads alert state"]


def test_local_es_key_is_looked_up_as_the_admin(monkeypatch):
    # The Instruqt preset's API key only sees its own keys: look the key up as its owner.
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, transport = _key_host(seen)
    with httpx.Client(transport=transport) as client:
        host._widen_local_es_key(client, [], [])
    [get] = [r for r in seen if r.method == "GET" and r.url.path == "/_security/api_key"]
    assert get.headers["authorization"].startswith("Basic ")


def test_local_es_key_not_visible_is_an_error(monkeypatch):
    _admin_env(monkeypatch)
    seen: list[httpx.Request] = []
    host, inner = _key_host(seen)

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/_security/api_key" and request.method == "GET":
            seen.append(request)
            return httpx.Response(200, json={"api_keys": []})
        return inner.handle_request(request)

    errors: list[str] = []
    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        host._widen_local_es_key(client, [], errors)
    assert not _key_puts(seen)
    assert errors and "not found" in errors[0]
