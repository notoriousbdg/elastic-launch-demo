# NOVA-7 Elastic Launch Demo — Learnings & API Reference

> **Keep in sync:** the o11y-launch-next-instruqt track runs a copy of this folder from
> `notoriousbdg/elastic-launch-demo@nightshift`. After a change here, sync that branch. See `../../CLAUDE.md`.

## Kibana Agent Builder API (9.4+/9.5)

### Tool Schema
```
POST /api/agent_builder/tools
{
  "id": "<tool-id>",
  "type": "index_search" | "esql" | "workflow",
  "description": "...",
  "configuration": {
    // for index_search:
    "pattern": "logs-*"           // NOT "index" — must be "pattern"
    // for esql:
    "query": "FROM logs-* | ...",
    "params": {}                  // REQUIRED even if empty
    // for esql with parameters:
    "query": "FROM logs,logs.* | WHERE body.text LIKE ?error_type | LIMIT 50",
    "params": {
      "error_type": {
        "description": "Wildcard pattern, e.g. *FuelPressureException*",
        "type": "string",
        "optional": false
      }
    }
  }
}
```

**Tool types:**
- `index_search` — searches an Elasticsearch index; requires `configuration.pattern`
- `esql` — runs an ES|QL query; requires `configuration.query` and `configuration.params`
- `workflow` — invokes a Kibana workflow; requires `configuration.workflow_id`

**Gotchas:**
- `index_search` requires `configuration.pattern`, NOT `configuration.index` — returns 400 otherwise
- `esql` requires `configuration.params: {}` even when empty — returns 400 otherwise
- `workflow` requires `configuration.workflow_id` — discover via `GET /api/workflows`
- No `name` field on tools — use `id` and `description` only

### Parameterized ES|QL Tools
ES|QL tools support named parameters so the LLM only provides values, not query structure.

**Parameter syntax in queries:**
- `?param_name` — for **values** (strings, numbers). The LLM provides the value; it's substituted safely.
- `??param_name` — for **identifiers** (field names, function names). Use when the LLM chooses which field to query.
- Ref: https://www.elastic.co/docs/reference/query-languages/esql/esql-rest#esql-rest-params
- Ref: https://github.com/elastic/elasticsearch/pull/122459 (double `??` for identifiers)

**Parameter schema in `configuration.params`:**
```json
"params": {
  "param_name": {
    "description": "Shown to LLM as parameter description",
    "type": "string",
    "optional": false
  }
}
```
- `type`: `"string"` (other types TBD)
- `optional`: `false` = required, `true` = optional
- Agent Builder auto-generates a JSON Schema from params and exposes it to the LLM

**CRITICAL: LIKE wildcards with parameters:**
- `CONCAT("*", ?param, "*")` does NOT work — returns validation error
- Instead use `LIKE ?param` and tell the LLM in the description to include wildcards: `"e.g. *FuelPressureException*"`
- `== ?param` works directly for exact string matching (no wildcards needed)

### Updating Existing Tools (PUT)
POST fails if the tool already exists. Use PUT to update:
```
PUT /api/agent_builder/tools/{tool_id}
{
  "description": "...",
  "configuration": { ... }
}
```
**CRITICAL**: PUT body must NOT include `id` or `type` — returns 400 if present.
Only `description` and `configuration` are accepted.

### ES|QL Syntax for Agent Tools
- `COUNT_IF()` does NOT exist — use `COUNT(*) WHERE condition`
- Example: `STATS errors = COUNT(*) WHERE severity_text == "ERROR", total = COUNT(*) BY field`
- Always test via `POST /_query` before deploying to tool configuration

### Agent Schema
```
POST /api/agent_builder/agents
{
  "id": "<agent-id>",
  "name": "...",
  "description": "...",
  "configuration": {
    "instructions": "...",           // System prompt goes here — NOT top-level "system_prompt"
    "tools": [
      { "tool_ids": ["tool1", "tool2", ...] }
    ]
  }
}
```

**Gotchas:**
- `id` is REQUIRED — returns 400 if missing
- System prompt is `configuration.instructions`, NOT `system_prompt` at top level
- Tools must be `configuration.tools: [{tool_ids: [...]}]` (array of objects with tool_ids array)
- If agent already exists, POST returns error; use PUT with agent ID to update
- **CRITICAL: Agent PUT truncates instructions** — The PUT endpoint for agents does NOT reliably update `configuration.instructions` (system prompt). The instructions may be silently truncated or ignored. **Workaround:** DELETE the agent first (`DELETE /api/agent_builder/agents/{agent_id}`), then POST to recreate it fresh. This is the only reliable way to update the system prompt.
- **Verification after deploy:** Always verify the deployed agent's instructions length and content via `GET /api/agent_builder/agents`. Compare against expected content to catch silent truncation.

### Conversations API

```
GET    /api/agent_builder/conversations                         — List all conversations for the current user
GET    /api/agent_builder/conversations?agent_id={agent_id}     — Filter by agent
DELETE /api/agent_builder/conversations/{conversation_id}       — Delete a conversation (irreversible)
```

- Required privilege: `agentBuilder:read`
- DELETE requires `kbn-xsrf: true` header
- DELETE returns `{"success": true}` on success
- Spaces-scoped path: `/s/{space_id}/api/agent_builder/conversations/{conversation_id}`
- List response: `{"results": [{id, agent_id, title, created_at, updated_at, user}]}`
- **Filtering by `agent_id` is the most reliable teardown strategy** — it captures all conversations for that agent regardless of title, without false positives from title matching

### Validation
```
GET /api/agent_builder/agents    — List all agents
GET /api/agent_builder/tools     — List all tools (includes readonly defaults; filter by readonly=false)
GET /api/agent_builder/skills    — List all skills (built-in + user-created)
```

---

## Kibana Agent Builder — Skills API (Technical Preview, 9.4+/9.5)

Skills are reusable instruction sets (markdown content) that can be attached to agents. They may also reference tools, giving the agent additional capabilities in a composable way.

### Skill Schema

```
POST /api/agent_builder/skills
{
  "id": "<skill-id>",
  "name": "...",
  "description": "...",
  "content": "...",             // Markdown instructions for the skill
  "tool_ids": ["tool1", ...],  // Optional: tool IDs this skill uses (max 100)
  "referenced_content": [      // Optional: inline reference docs (max 100)
    {
      "name": "...",
      "relativePath": "...",
      "content": "..."
    }
  ]
}
```

**Required fields:** `id`, `name`, `description`, `content`

**Field notes:**

- `content` — Markdown string; this is the skill's instruction body shown to the agent
- `tool_ids` — array of tool IDs from the tool registry; defaults to `[]`
- `referenced_content` — inline reference material the skill can cite; each item requires `name`, `relativePath`, and `content`

**Gotchas:**

- Requires `kbn-xsrf: true` header on all mutating requests (POST, PUT, DELETE)
- Built-in (plugin-provided) skills are read-only — cannot be updated or deleted
- Skills do NOT have a `type` field (unlike tools)
- `include_plugins=true` query param on GET includes built-in skills from plugins

### Updating Existing Skills (PUT)

POST fails if the skill already exists. Use PUT to update:
```
PUT /api/agent_builder/skills/{skill_id}
{
  "name": "...",
  "description": "...",
  "content": "...",
  "tool_ids": ["tool1", ...],
  "referenced_content": [...]
}
```
**Note:** PUT body must NOT include `id` — only `name`, `description`, `content`, `tool_ids`, and `referenced_content` are accepted.

### Deleting Skills (DELETE)

```
DELETE /api/agent_builder/skills/{skill_id}?force=false
```

- Returns `{"success": true}` on success
- If agents still reference the skill, returns **409 Conflict** with a list of affected agents unless `force=true`
- `force=true` removes the skill from all referencing agents before deleting
- Built-in skills cannot be deleted (will return an error)

### Attaching Skills to Agents

Skills are attached via **`configuration.skill_ids`** — a flat array of skill ID strings inside `configuration`. Both `configuration.skills` (object array) and top-level `skills` return 400 "Additional properties are not allowed".

```json
POST /api/agent_builder/agents
{
  "id": "<agent-id>",
  "name": "...",
  "description": "...",
  "configuration": {
    "instructions": "...",
    "tools": [{ "tool_ids": ["tool1"] }],
    "skill_ids": ["skill1", "skill2"]
  }
}
```

Other optional `configuration` fields from the OpenAPI spec: `plugin_ids`, `enable_elastic_capabilities` (boolean), `workflow_ids` — all arrays with max 100 items.

### Spaces Support

All skill endpoints support space-scoped paths:
```
/s/{space_id}/api/agent_builder/skills
/s/{space_id}/api/agent_builder/skills/{skillId}
```

### Listing and Inspecting Skills

```
GET /api/agent_builder/skills                     — List all skills
GET /api/agent_builder/skills?include_plugins=true — Include built-in plugin skills
GET /api/agent_builder/skills/{skill_id}          — Get a specific skill by ID
```

---

## Kibana Saved Objects API (9.4+/9.5)

### Available Endpoints
| Endpoint | Status |
|----------|--------|
| `POST /api/saved_objects/_import` | Works |
| `POST /api/saved_objects/_export` | Works |
| `GET /api/saved_objects/_find` | **DISABLED** on serverless |
| `GET /api/saved_objects/<type>/<id>` | **DISABLED** on serverless |
| `DELETE /api/saved_objects/<type>/<id>` | **DISABLED** on serverless |

### Dashboard Import with Lens Panels — CRITICAL FIX

**Problem:** Importing dashboards with by-value Lens panels (embeddableConfig.attributes) causes HTTP 500 on Kibana serverless 9.4+/9.5 when the panel schema is wrong.

**Root Cause:** Without migration version fields, Kibana cannot determine which migrations to run on the embedded Lens state and crashes instead of gracefully handling it.

**Fix:** Add these two fields to the dashboard saved object:
```json
{
  "attributes": { ... },
  "id": "my-dashboard",
  "type": "dashboard",
  "coreMigrationVersion": "8.8.0",
  "typeMigrationVersion": "10.3.0",
  "references": [],
  "managed": false
}
```

**Key facts:**
- `coreMigrationVersion: "8.8.0"` — required for all saved objects on serverless
- `typeMigrationVersion: "10.3.0"` — required for dashboard type specifically
- Without these, ANY `embeddableConfig.attributes` (even `{title: "X"}`) causes 500
- Bare Lens panels (no embeddableConfig.attributes) import fine without migration versions
- Empty dashboards (no panels) import fine without migration versions
- `compatibilityMode=true` does NOT fix the issue — still 500

### Lens Panel Reference Format

For by-value Lens panels inside panelsJSON, use this reference name format:
```
"indexpattern-datasource-layer-<layerId>"
```

For exported dashboards with by-reference panels, Kibana uses:
```
"<panelIndex>:<panelRefName>"   (e.g., "p1:panel_p1")
```

### Verification (Serverless-Compatible)

Use `_export` instead of `_find` or `_get`:
```bash
POST /api/saved_objects/_export
{"objects": [{"type": "dashboard", "id": "my-dashboard-id"}], "includeReferencesDeep": false}
```

---

## Elasticsearch API Notes

### Bulk Indexing
```
POST /_bulk?refresh=true
{"index":{"_index":"my-index","_id":"doc-id"}}
{"field":"value"}
```
- Use `?refresh=true` to make docs immediately searchable
- Content-Type must be `application/x-ndjson`

### Index Creation
- On serverless, creating an index that already exists returns an error (not idempotent)
- Wrap in error handling: `|| log_warn "may already exist"`

### Security API — Roles and Users

**Role creation/update:**
```
PUT /_security/role/{role_name}
Authorization: ApiKey {api_key}
Content-Type: application/json
```

- Body uses the **ES native role format**: `applications`, `cluster`, `indices`, `metadata`, `run_as`
- `transient_metadata` is **read-only** — strip it from the body before PUT or the request will fail
- Do NOT use Kibana's `PUT /api/security/role/{name}` if your role JSON uses the native ES format with `application: "kibana-.kibana"` — that endpoint expects a different schema with a `kibana` array
- Use `_es_headers()` (no `kbn-xsrf`), not `_kibana_headers()`

**User creation/update:**
```
PUT /_security/user/{username}
Authorization: ApiKey {api_key}
Content-Type: application/json
```

- `password` is **required** for new users; omit it to keep an existing user's password unchanged
- Accepted fields: `password`, `roles`, `full_name`, `email`, `enabled`, `metadata`
- `username` in the body is ignored (taken from the URL path); strip it or leave it — both work
- Use `_es_headers()`, not `_kibana_headers()`

**Conditional provisioning pattern** — gate role/user creation on an env var so deployments without a guest password skip the step entirely:
```python
ro_password = os.getenv("KIBANA_RO_PASSWORD", "").strip()
if ro_password:
    # create role, then user with password=ro_password
```

---

## OTLP Telemetry Patterns

### Data Stream Routing
Resource attributes control data stream routing:
```python
"data_stream.type": "logs"      # → logs-*
"data_stream.dataset": "generic" # → *-generic.*
"data_stream.namespace": "default" # → *-*.default
```

**CRITICAL — Host Metrics & Infrastructure UI:**
Do NOT set `data_stream.*` attributes on host metrics. The Elastic OTLP endpoint
auto-routes based on the scope name (hostmetricsreceiver scraper names):
- With `data_stream.dataset="generic"` → `metrics-generic.otel-default` (Infrastructure UI ignores this)
- Without `data_stream.*` → `metrics-hostmetricsreceiver.otel-default` (Infrastructure UI finds this)

The Elastic OTLP endpoint recognizes the scraper scope names and routes accordingly.
This is the same behavior as the real OTel Collector — it doesn't set `data_stream.*` either.

### Trace Span Kinds
```python
SPAN_KIND_INTERNAL = 1
SPAN_KIND_SERVER = 2
SPAN_KIND_CLIENT = 3
```

### Trace Status Codes
```python
STATUS_CODE_OK = 1
STATUS_CODE_ERROR = 2
```

### Host Metrics — Infrastructure UI
Must use exact OTel Collector scraper scope names for Elastic Infrastructure UI recognition:
```
github.com/open-telemetry/opentelemetry-collector-contrib/receiver/hostmetricsreceiver/internal/scraper/<name>scraper
```
Where `<name>` is: load, cpu, memory, disk, filesystem, network, processes

Required resource attributes (from Elastic System OTel Assets guide):
- `host.name`, `host.id`, `host.arch`, `host.ip`, `host.mac`
- `host.cpu.vendor.id`, `host.cpu.family`, `host.cpu.model.id`, `host.cpu.model.name`, `host.cpu.stepping`, `host.cpu.cache.l2.size`
- `os.description`, `os.type`

Required metrics (must be enabled explicitly on upstream Collector):
- `system.cpu.utilization`, `system.cpu.logical.count`, `system.memory.utilization`
- All others enabled by default: `system.cpu.time`, `system.cpu.load_average.*`, `system.memory.usage`, `system.disk.io`, `system.network.io`, etc.

---

## Kibana Workflows API

### Routes (9.4.0+)

Only the 9.4+ paths are supported; there is no fallback to the pre-9.4 routes. The deployer
helpers `_wf_create`, `_wf_search` and `_wf_delete` (`elastic_config/deployer_workflows.py`), the
SLO refresh, and `/api/daily-update` in `app/main.py` all call these directly.

| Operation | Path |
| --------- | ---- |
| Create single | `POST /api/workflows/workflow` body `{"yaml":"..."}` |
| Bulk create | `POST /api/workflows` body `{"workflows":[...]}` |
| Search/list | `GET /api/workflows` |
| Get by ID | `GET /api/workflows/workflow/{id}` |
| Update | `PUT /api/workflows/workflow/{id}` |
| Delete | `DELETE /api/workflows/workflow/{id}` |
| Run | `POST /api/workflows/workflow/{id}/run` |
| Execution status | `GET /api/workflows/executions/{id}` |

**CRITICAL:** `POST /api/workflows` is the **bulk create** endpoint expecting
`{"workflows": [...]}`. Sending `{"yaml": "..."}` to it returns:
`{"statusCode":400,"error":"Bad Request","message":"[{\"expected\":\"array\",\"path\":[\"workflows\"]}]"}`
Use `POST /api/workflows/workflow` for single workflow creation.

### CRITICAL: Required Header
All workflow endpoints require `x-elastic-internal-origin: kibana` header.
Without it, returns 400: "exists but is not available with the current configuration".
This header is needed for pre-GA internal Kibana APIs.

### Workflow YAML Schema (workflow-schema-strict-with-dynamic-connectors.json)

**Required top-level fields:**
| Field | Required | Description |
|-------|----------|-------------|
| `name` | Yes | Human-readable workflow name |
| `steps` | Yes | Array of step objects (at least 1) |
| `version` | No | String, e.g. `"1"` |
| `description` | No | Purpose/explanation |
| `triggers` | No | Array of trigger objects (defaults to manual) |
| `inputs` | No | Array of `{name, type, required, default, description}` |
| `consts` | No | Constants referenced via `{{ consts.key }}` |
| `tags` | No | Array of strings for categorization |
| `outputs` | No | Workflow output definitions |
| `settings` | No | Timeout, retries, log level |
| `enabled` | No | Boolean |

**NOT valid top-level:** `trigger` (singular), `input` (singular), `metadata`.

### Trigger Types
```yaml
triggers:
  - type: manual          # Default if triggers omitted
  - type: scheduled       # Cron/interval
    with:
      every: "5m"         # Simple interval (30s, 5m, 2h, 1d)
  - type: alert           # Fired by alert rules
```

### Input Format
```yaml
inputs:
  - name: my_param
    type: string           # string, number, boolean, array, object
    required: true
    default: "fallback"
    description: "What this does"
```

### Valid Step Types
| Type | Description | Key `with` fields |
|------|-------------|-------------------|
| `console` | Log a message | `message` |
| `http` | HTTP request | `url`, `method`, `headers`, `body`, `timeout` |
| `elasticsearch.search` | ES search | `index`, `size`, `query` (NO `aggs`, `sort`, `_source`, `match_phrase`) |
| `elasticsearch.esql.query` | ES\|QL query | `query`, `format` (use `json`) |
| `elasticsearch.index` | Index a doc | `index`, `document`, `id`, `refresh` |
| `elasticsearch.request` | Generic ES | `method`, `path`, `headers`, `body` |
| `elasticsearch.indices.exists` | Check index | `index` |
| `elasticsearch.indices.create` | Create index | `index`, `mappings` |
| `if` | Conditional | `condition`, `steps`, `else` |
| `foreach` | Loop | `foreach` (expr), `steps` |
| `data.set` | Set variables | `var` (array of key-value pairs) |
| `wait` | Delay | `duration` (e.g. "30s") |
| `ai.agent` | AI agent call | `message` + `agent-id` (step-level) |
| `ai.prompt` | AI prompt | `prompt`, `schema` + `connector-id` |
| `email` | Send email | `to` (array), `subject`, `message` + `connector-id` |
| `slack` | Slack message | `message` + `connector-id` |
| `jira` | Jira ticket | `projectKey`, `summary` + `connector-id` |
| `kibana.request` | Kibana API | `method`, `path`, `body` |

**CRITICAL: `ai.agent` agent-id placement.** The `agent-id` for `ai.agent` steps MUST be
at the **step level** (like `connector-id`), NOT inside `with`. If placed inside `with`,
the workflow engine silently strips it and the agent step may fail or use a wrong default agent.
```yaml
# CORRECT — agent-id at step level
- name: invoke_agent
  type: ai.agent
  agent-id: nova7-launch-anomaly-analyst
  with:
    message: "Perform root cause analysis..."

# WRONG — agent_id inside with (silently stripped!)
- name: invoke_agent
  type: ai.agent
  with:
    agent_id: nova7-launch-anomaly-analyst   # ← STRIPPED BY ENGINE
    message: "..."
```

**NOT valid step types:** `condition`, `branch`, `elasticsearch_query`, `webhook`,
`index` (use `elasticsearch.index`), `script`, `connector`, `agent` (use `ai.agent`),
`parallel`, `wait_then_query`.

### Step Structure
```yaml
- name: step_name          # REQUIRED — unique identifier (NOT "id")
  type: step_type          # REQUIRED
  with:                    # Parameters (NOT "params")
    key: value
  connector-id: "..."      # For connector steps (slack, jira, ai.prompt)
  agent-id: "..."          # For ai.agent steps — MUST be at step level
  condition: "expr"        # Conditional execution
  on-failure:              # Error handling
    retry:
      max-attempts: 3
      delay: "5s"
    continue: true
  timeout: "30s"
```

### CRITICAL: `elasticsearch.search` — Schema Restrictions
The workflow schema for `elasticsearch.search` is extremely restrictive. Only
`index`, `size`, and `query` reliably work. Many common ES features are NOT allowed:
- `sort` → causes `Valid: false` (name shows as "Untitled workflow", `definition: null`)
- `aggs` → causes validation warnings; use `size: 0` + `hits.total.value` for counts
- `_source` → rejected; use small `size` instead of source filtering
- `exists` query → causes `Valid: false`; use `must_not` + `match` as alternative

**Allowed `with` fields for `elasticsearch.search`:** `index`, `size`, `query`.

**Workarounds:**
- **Counting:** `size: 0` query → `{{ steps.X.output.hits.total.value }}`
- **Sorting:** Use wide time ranges (`now-30m`) to compensate for no `sort`
- **Source filtering:** Use small `size` (1-5) to limit payload

### Template Variables
| Context | Syntax | Example |
|---------|--------|---------|
| Inputs | `{{ inputs.name }}` | `{{ inputs.channel }}` |
| Step output | `{{ steps.name.output.path }}` | `{{ steps.search.output.hits.total.value }}` |
| Constants | `{{ consts.key }}` | `{{ consts.api_key }}` |
| Loop item | `{{ foreach.item.field }}` | `{{ foreach.item._source.name }}` |
| Workflow | `{{ workflow.name }}` | Workflow metadata |
| Execution | `{{ execution.id }}` | Execution metadata |

**Expression types:**
- `{{ }}` — inserts as string
- `${{ }}` — preserves data types (arrays, objects)
- Liquid filters supported: `json`, `json_parse`, `base64_encode`, `upcase`, `downcase`, `replace`, `map`, `where`, `sort`, `join`, `filter`

### Debugging Invalid Workflows
When `valid: false`:
1. Name shows as "Untitled workflow" = YAML parsing/schema failure (not just a step error)
2. `definition: null` = schema didn't match at all
3. No error details in API response — must bisect by removing steps
4. Strategy: start with minimal workflow (1 step), add steps back one at a time
5. Common causes: `sort` in es.search, `match_phrase` in es.search, wrong step type names, `params` instead of `with`, `id` instead of `name` on steps

### Example: Minimal Valid Workflow
```yaml
version: "1"
name: My Workflow
triggers:
  - type: manual
inputs:
  - name: query
    type: string
    default: "test"
steps:
  - name: search
    type: elasticsearch.search
    with:
      index: "logs-*"
      size: 10
      query:
        bool:
          filter:
            - range:
                "@timestamp":
                  gte: "now-5m"
  - name: log_result
    type: console
    with:
      message: "Found {{ steps.search.output.hits.total.value }} results"
```

---

## Kibana Streams Significant Events API (Technical Preview, 9.2.0+)

### Endpoints
```
POST /api/streams/_enable                      — Enable Streams (idempotent)
GET  /api/streams                              — List available streams
POST /api/streams/{name}/_fork                 — Fork a stream into a child stream
DELETE /api/streams/{name}                     — Delete a stream (also removes its significant events)
POST /api/streams/{name}/queries/_bulk         — Bulk create/update/delete queries
GET  /api/streams/{name}/queries               — List queries on a stream
DELETE /api/streams/{name}/queries/{id}        — Delete a single query
```

### Forking a Stream (per-scenario isolation)

Each scenario forks `logs.otel` into a namespace-specific child stream (`logs.otel.{ns}`) filtered by `resource.attributes.service.namespace`. Significant events (queries) are then attached to the child stream, not the root stream.

```json
POST /api/streams/logs.otel/_fork
{
  "where": {
    "field": "resource.attributes.service.namespace",
    "eq": "gaming"
  },
  "status": "enabled",
  "stream": {
    "name": "logs.otel.gaming"
  }
}
```

- Non-2xx on fork is non-fatal — log a warning and continue (stream may already exist on redeploy)
- On teardown, `DELETE /api/streams/logs.otel.{ns}` removes the stream **and** all its significant events in one call — no need to enumerate and delete individual queries
- The fork is server-side routing: OTLP data still ingests to `logs.otel`; the fork rule copies matching documents to the child stream automatically

### CRITICAL: Required Headers
All Streams endpoints require both:
- `kbn-xsrf: true`
- `x-elastic-internal-origin: kibana`

### Query Schema — `esql` format (current, 9.4+/9.5)

```json
{
  "operations": [
    {
      "index": {
        "id": "my-query-id",
        "title": "Human-readable title",
        "description": "",
        "esql": {
          "query": "FROM logs.otel.{ns},logs.otel.{ns}.* METADATA _id, _source | WHERE body.text LIKE \"*ERROR_CODE*\" AND severity_text == \"ERROR\""
        }
      }
    }
  ]
}
```

**Gotchas:**

- `description` is **REQUIRED** as of 9.4.0 — omitting it returns 400 `invalid_union` ZodError; an empty string `""` is acceptable
- The `esql` field (object with `query` string) is the current supported format — use `FROM logs.otel.{ns},logs.otel.{ns}.*` for OTLP log streams (where `{ns}` is the scenario namespace)
- The `kql` field was used in earlier versions; `esql` is now preferred for semantic searchability
- The `filter` DSL (`and`/`or`/`eq` combinators) from the API docs does **NOT** work
- `evidence` and `feature` fields are optional metadata (they get stored but are not the detection mechanism)
- Delete operations in bulk: `{"delete": {"id": "query-id"}}`
- IDs should be prefixed for easy cleanup (e.g., `nova7-se-ch01`)

### KQL Query Format
KQL inside the `kql.query` field uses standard Kibana Query Language:
```
attributes.error.type: "ThermalCalibrationException" AND attributes.sensor.type: "thermal" AND attributes.vehicle_section: "engine_bay"
```

**Field mapping note:** OTLP log record attributes (set as `"error.type"` in code) become
`attributes.error.type` in the Elasticsearch index after OTLP ingestion.

### Stream Name Discovery
- `GET /api/streams` returns available streams
- For OTLP logs, the root stream is `logs.otel`; each scenario forks this into `logs.otel.{ns}` (e.g. `logs.otel.gaming`)
- Significant events and all ES|QL queries should target the child stream `logs.otel.{ns},logs.otel.{ns}.*`
- Stream must contain data for queries to match

### Verification
```bash
GET /api/streams/{name}/queries
# Response: {"queries": [{id, title, kql: {query: "..."}, ...}, ...]}
```
Count queries with your prefix to verify deployment.

---

## Kibana Lens Panel Format (9.4+/9.5) — By-Value formBased

When creating Lens by-value panels (embedded in panelsJSON), the format must exactly match what Kibana 9.4+/9.5 expects. Export a working built-in [OTel] dashboard panel to see the reference format.

### Layer Structure (inside `datasourceStates.formBased.layers`)
```json
{
  "<layer-uuid>": {
    "columnOrder": ["<col-uuid-1>", "<col-uuid-2>"],
    "columns": { ... },
    "ignoreGlobalFilters": false,
    "incompleteColumns": {},
    "sampling": 1
  }
}
```
**All three extra fields** (`ignoreGlobalFilters`, `incompleteColumns`, `sampling`) are **required** — without them, Kibana throws `Cannot read properties of undefined (reading 'columnOrder')`.

### State Structure
```json
{
  "adHocDataViews": {},
  "datasourceStates": { "formBased": { "layers": { ... } } },
  "filters": [],
  "internalReferences": [],
  "query": { "language": "kuery", "query": "" },
  "visualization": { ... }
}
```

### Panel Wrapper
```json
{
  "embeddableConfig": {
    "attributes": {
      "description": null,
      "references": [...],
      "savedObjectId": null,
      "state": { ... },
      "title": "",
      "type": "lens",
      "visualizationType": "lnsXY"
    },
    "enhancements": {},
    "syncColors": false,
    "syncCursor": true,
    "syncTooltips": false
  },
  "gridData": { "h": 12, "i": "p1", "w": 24, "x": 0, "y": 0 },
  "panelIndex": "p1",
  "title": "Panel Title",
  "type": "lens"
}
```

### Count Column `sourceField`
Use `"sourceField": "___records___"` (NOT `"Records"`) for count operations.

### lnsXY Visualization — Required Fields
All lnsXY panels MUST include `legend` and `valueLabels`:
```json
{
  "legend": {"isVisible": true, "position": "right"},
  "valueLabels": "hide",
  "preferredSeriesType": "area_stacked",
  "layers": [...]
}
```
Without `legend.isVisible`, Kibana throws `Cannot read properties of undefined (reading 'isVisible')` and the panel silently shows no data.

### lnsDatatable Visualization — Required Fields
Datatable columns need `isTransposed` and `isMetric`, plus `paging` and `sorting`:
```json
{
  "columns": [
    {"columnId": "...", "isTransposed": false, "isMetric": false},
    {"columnId": "...", "isTransposed": false, "isMetric": true}
  ],
  "layerId": "...",
  "layerType": "data",
  "paging": {"enabled": true, "size": 10},
  "sorting": null
}
```

### lnsHeatmap Visualization — Include Legend
Heatmap panels should include `"legend": {"isVisible": true, "position": "right"}`.

### terms Column — Include Bucket Params
Terms columns should include `missingBucket` and `otherBucket` params:
```json
"params": {
  "size": 10,
  "orderDirection": "desc",
  "orderBy": {"columnId": "...", "type": "column"},
  "missingBucket": false,
  "otherBucket": false
}
```

### Panel Attributes — Avoid null Fields
The working OTel panels do NOT include `"description": null` or `"savedObjectId": null`. Omit these entirely rather than setting to null.

### Generator packages are pinned to the generator's version

Step 20 installs each integration package at the version its generator cites in `SOURCE_INTEGRATION` (`generator_engine.registry.package_versions`), not the newest release, so the installed dashboards, alerts, SLOs and ML jobs are always the ones the generator was built and tested against. A pin Fleet cannot install falls back to the latest version and is called out in the step detail ("NOT at the generator's version"). Fleet installs with `force`, so a newer version already on the cluster is moved back to the pin.

Upgrading a package is a generator change: preview with `python3 scripts/audit_package_coverage.py <generator_id> --latest`, bump the citation, fix what the audit reports (it checks the cited version), and refresh `scripts/snapshot_alert_identity.py <id>` and `scripts/snapshot_package_templates.py <id>`. `tests/test_package_pins.py` fails on a missing or conflicting citation, or on fixtures from another version.

### Generator Script
Use `elastic_config/dashboards/generate_exec_dashboard.py` to regenerate the NDJSON — it produces correct Kibana 9.4+/9.5 format with random UUIDs for layer/column IDs.

---

## OTLP Field Mapping Reference

When OTLP data is ingested by Elastic, field paths differ from what you set in code:

| Set in OTLP Code | Actual ES Field Path | Notes |
|-------------------|---------------------|-------|
| Log attribute `error.type` | `attributes.error.type` | Log attributes → `attributes.*` |
| Log attribute `nf_conntrack.count` (an `rca_clues` key) | `attributes.nf_conntrack.count` | Fault logs carry the channel's `rca_clues` as attributes |
| Resource attr `service.name` | `resource.attributes.service.name` | Resource attrs → `resource.attributes.*` |
| Resource attr `cloud.provider` | `resource.attributes.cloud.provider` | |
| Severity | `severity_text` | NOT `severityText` or `log.level` |
| Log body | `body` | NOT `message` |
| Data stream dataset | `data_stream.dataset` includes `.otel` | e.g., `nginx.access.otel` not `nginx.access` |

### CRITICAL: Passthrough Mapping on `logs` Stream

The `attributes` field on the `logs` data stream uses **passthrough** mapping type.
This means individual attribute keys (e.g., `attributes.error.type`, `attributes.dns.upstream`)
are stored in `_source` but are **NOT indexed** — they cannot be searched, filtered, or
aggregated with term/match/range queries or ES|QL WHERE clauses.

**Indexed (queryable) fields on `logs`:**
| Field | Type | Values |
|-------|------|--------|
| `body.text` | text | Log message body — error type names appear here |
| `severity_text` | keyword | `INFO`, `WARN`, `ERROR` |
| `log.level` | keyword | Same as `severity_text` |
| `service.name` | keyword | 9 services (e.g., `fuel-system`, `navigation`) |
| `resource.attributes.service.name` | keyword | Same as `service.name` |
| `event_name` | keyword | Top-level field; set only by generators that emit real OTel events (fault logs no longer carry a callback_url/user_email JSON blob here — see `{ns}-notify-context`) |
| `@timestamp` | date | Event timestamp |

**NOT indexed (source-only) fields:** `attributes.*`, `resource.attributes.cloud.*`,
`resource.attributes.host.*` (except `host.name`).

**Consequence:** All queries (KQL, ES query DSL, ES|QL) that need to filter by error type
must use `body.text` instead of `attributes.error.type`. Examples:
- **KQL:** `body.text: "FuelPressureException" AND severity_text: "ERROR"`
- **ES query DSL:** `{"match_phrase": {"body.text": "FuelPressureException"}}`
- **ES|QL:** `WHERE body.text LIKE "*FuelPressureException*" AND severity_text == "ERROR"`

This affects: significant event queries, alert rules, workflow ES search steps, and agent tools.

### Required Host Metric Resource Attributes
These must be set for OTel dashboards to fully work:
```
host.name, host.id, host.arch, host.type, host.image.id
host.cpu.model.name, host.cpu.vendor.id, host.cpu.family
host.cpu.model.id, host.cpu.stepping, host.cpu.cache.l2.size
host.ip (array), host.mac (array)
os.type, os.description
cloud.provider, cloud.platform, cloud.region, cloud.availability_zone
```

### Required Host Metrics (for OTel dashboard panels)
Beyond the defaults (`system.cpu.time`, `system.memory.usage`, `system.disk.io`, `system.network.io`), these are needed:
- `system.disk.io_time` — disk IO time cumulative counter (per device + direction)
- `system.network.packets` — packet counts (per device + direction)
- `system.network.dropped` — dropped packet counts
- `system.network.errors` — error counts
- `system.processes.created` — cumulative process creation count

---

## Kibana Data Views

The OTel dashboards expect these data views to exist:
- `logs.otel.{ns}` (ID) / `logs.otel.{ns},logs.otel.{ns}.*,logs-*` (title/pattern) — scenario-scoped Logs view for Exec Dashboard; ID is namespace-specific so multiple scenarios coexist
- `logs-*` — generic OTel log view (shared; do NOT delete on teardown)
- `metrics-*` — for host/system metrics dashboards
- `traces-*` — for APM/trace dashboards
- `metrics-hostmetricsreceiver.otel-*` — required by OTel Host Details dashboards

Create via:
```bash
POST /api/data_views/data_view
{"data_view": {"id": "logs.otel.gaming", "title": "logs.otel.gaming,logs.otel.gaming.*,logs-*", "name": "Gaming Logs", "timeFieldName": "@timestamp"}, "override": true}
```

**ES|QL control data views (Kibana 9.6):** package dashboards whose pinned `options_list_control` uses `values_source: esql` (the GCP OTel packs) look up an ad-hoc data view with id `sha256("esql-<FROM pattern>-@timestamp")` that Kibana never saves, so each control shows "Could not locate that data view (id: …), click here to re-create it". The integrations step (`_ensure_esql_control_data_views` in `deployer_integrations.py`) exports each installed package's dashboards and saves a data view with that id, title = the pattern, time field `@timestamp`. Package dashboards are not edited.

**CRITICAL: Dashboard panel references must match the deployed data view ID.** Lens panels embed `{"id": "<data_view_id>", "type": "index-pattern"}` references in their `embeddableConfig.attributes.references` array. If the data view ID used by the dashboard generator (`DATA_VIEW_ID_LOGS` in `generate_exec_dashboard.py`) does not exactly match the ID of the data view created by `deployer_views.py`, Kibana silently fails to resolve those panels — the dashboard imports with no error but affected panels are blank/missing. Always keep both in sync. In `generate_exec_dashboard.py`, the local variable `DATA_VIEW_ID_LOGS = f"logs.otel.{namespace}"` at the top of `_build_dashboard_ndjson()` shadows the module-level constant to ensure the generated references match the deployed data view ID.

---

## Kibana Alerting API

### Alert Rules
```
POST /api/alerting/rule
{
  "name": "Rule Name",
  "rule_type_id": ".es-query",
  "consumer": "alerts",
  "schedule": { "interval": "30s" },
  "params": {
    "searchType": "esQuery",
    "index": ["logs-*"],
    "esQuery": "{ \"query\": { ... } }",
    "timeField": "@timestamp",
    "timeWindowSize": 1,
    "timeWindowUnit": "m",
    "threshold": [0],
    "thresholdComparator": ">"
  },
  "actions": [{ "group": "query matched", "id": "<connector-id>", "params": {...} }],
  "tags": ["nova7"]
}
```

### Native Workflows Connector (Preferred)
Use the built-in `.workflows` system action to trigger workflows directly from alert rules.
No need to create a webhook connector — the system connector ID is `system-connector-.workflows`.

```json
"actions": [{
  "group": "query matched",
  "id": "system-connector-.workflows",
  "params": {
    "subAction": "run",
    "subActionParams": {
      "workflowId": "<workflow-id>",
      "inputs": {
        "channel": 1,
        "error_type": "SomeException",
        "subsystem": "propulsion",
        "severity": "high"
      }
    }
  },
  "frequency": {
    "summary": false,
    "notify_when": "onActiveAlert",
    "throttle": null
  }
}]
```

**CRITICAL:**
- `.workflows` is a **system action type** — you CANNOT create a connector for it (`POST /api/actions/connector` returns "System action creation is forbidden")
- The workflow MUST have `type: alert` in its `triggers` list for the Workflows connector to appear in the UI
- `subAction` must be `"run"` — any other value is rejected
- **`subActionParams.inputs` resolves BLANK in workflow steps** — values passed via `inputs` in the alert action are NOT accessible as `{{ inputs.X }}` in the workflow. They resolve to empty strings in ALL step types (search, console, email, http). Use `event.*` namespace instead (e.g., `event.rule.tags[1]`, `event.rule.name`)
- Alert context is available via `event.*` namespace: `event.rule.name`, `event.rule.tags[N]`, `event.alerts[0].kibana.alert.*`, `event.spaceId`
- Encode key data in alert rule `tags` for easy workflow access: `tags: ["nova7", "FuelPressureException"]` → `{{ event.rule.tags[1] }}`

### HITL vs Auto-Remediate: Two-Workflow Pattern

Channels 1-15 use a HITL workflow; channels 16-20 use an auto-remediate workflow. Two separate
workflow YAML files are deployed; the deployer routes each alert rule to the correct workflow.

**Tag encoding convention** (since inputs are blank, all per-channel data goes in tags):
```
tags[0] = namespace          (e.g. "nova7")
tags[1] = error_type         (e.g. "RSO-TRACKING-LOSS")
tags[2] = remediation_action (all channels, e.g. "reset_safety_system")
tags[3] = channel number     (all channels, e.g. "20")
```

HITL channels (1–15) carry the same tags as auto-remediate channels (16–20); the HITL workflow asks the agent to call `remediation_action` with `approval_mode: required`, and `waitForInput` pauses for operator approval inside the Agent Builder conversation. There is no separate chat Yes/No step — `waitForInput`, relayed by the agent, is the single approval gate.

**Alert rule naming** (`alert_rule_name` in `deployer_alerting.py`, classic and Universal rules):

- HITL (channels 1–15): `"{scenario_name}: {channel_name}"`
- Auto-Remediate (channels 16–20): `"{scenario_name}: {channel_name} (Auto-Remediate)"`

No channel number in the name: Nightshift and the case title show it to the audience. The channel stays in the rule id (`{ns}-chNN`), the tags and the `channel` column. Truncated to 160 characters. Rules from before the rename were named `"{scenario_name} CHNN: ..."`; cleanup still recognises them (`is_scenario_alert_rule`).

**Who triggered the fault** is no longer on the log records. `Instance.trigger_channel` (`app/instance.py`) writes `{"@timestamp", error_type, user_email, callback_url}` to the `{ns}-notify-context` index at trigger time (created with an explicit mapping by `WORKFLOW_INDEX_MAPPINGS` in `deployer_base.py`, deleted at teardown with the other workflow indices; the old `{ns}-chaos-context` is deleted too via `LEGACY_WORKFLOW_INDEX_SUFFIXES`). The notification workflows read `user_email` with `FROM __NS__-notify-context | WHERE error_type == <the alert's error_type>` instead of GROKing an `event_name` JSON blob, so each channel's investigation emails whoever triggered that channel. The document carries no channel number or deployment id: Nightshift can query any index, and those would show the audience the fault was injected.

**Case title** for both HITL and auto-remediate is generated by a top-level `create_case_title` `ai.agent` step (Haiku connector, 12-word operational title) and written as `"{{ steps.create_case_title.output.message | strip }}"`. Teardown still keys off the `"__NS__"` tag, not the title.

**Workflow file naming and deployer lookup** (`elastic_config/deployer_alerting.py`):

```python
# Exact key names match filenames (without .yaml):
notification_wf_id    = self._workflow_ids.get("significant_event_notification", "")
auto_remediate_wf_id  = self._workflow_ids.get("significant_event_notification_auto_remediate", "")
```

Do NOT use a fuzzy "notification in name" search — both workflow names contain "Notification".
When falling back to `_wf_search`, distinguish by presence/absence of "Auto-Remediate" in the name.

**Steps shared by both workflows** (RCA → case):

1. `run_rca` — typed `ai.agent`, Sonnet connector, 15m timeout + retry, `create-conversation: true`
2. `create_case_title` — typed `ai.agent`, Haiku connector, 2m timeout + exponential retry; must stay top-level (same recovered `if` as `run_rca`)
3. `create_case` — title from `steps.create_case_title.output.message`; description Liquid-rewrites `__CONVERSATION_URL__` via `context.kibanaUrl`
4. `attach_alert_to_case` — MUST be immediately after `create_case` (HTTP 400 if case is already closed when this runs)

**HITL steps** (after `attach_alert_to_case`):

1. `request_remediation` — `kibana.request` to `/api/agent_builder/converse` with `conversation_id`; asks the agent to call the `{ns}_remediation_action` workflow tool with `approval_mode: required`. The workflow's `waitForInput` step pauses at `WAITING_FOR_INPUT`; the agent relays the approval request and resumes the execution (`platform.core.resume_workflow_execution`) with the operator's reply. Agent Builder has no native UI form for `waitForInput`, so that resume tool must stay on the agent; the prompt tells it to relay the request and end its turn rather than answer for the operator. On approve, remediation is queued and the case closes; on deny, a denial comment is posted and the case stays open. Timeout is 30m.

**Auto-remediate steps** (after `attach_alert_to_case`):

1. `request_remediation` — `kibana.request` to `/api/agent_builder/converse` with `conversation_id`; asks the agent to call the `{ns}_remediation_action` workflow tool with `approval_mode: skip`, `dry_run: false`, plus `action_type`, `channel`, `error_type`, and `case_id`. `approval_mode: skip` bypasses `waitForInput`. The tool queues remediation for `RemediationPoller`, comments the case, and closes it.

The `RemediationPoller` (`app/chaos/remediation_poller.py`) picks up pending queue entries and calls `chaos_controller.resolve(channel, force=True)` — no changes needed there.

### Universal Alerting (v2) — serverless chaos rules

On serverless (`_stack_generation() == "serverless"`) the 20 chaos-channel rules are Universal alert rules, not classic `.es-query` rules. ECH 9.5/9.6 keep the classic path described above, unchanged. Code: `universal_rule_body` / `universal_policy_bodies` and `_deploy_universal_rules` in `deployer_alerting.py`; tests in `tests/test_universal_alerting.py`.

**Shape.** `PUT /api/alerting/v2/rules/{ns}-chNN` (`kind: alert`, ES|QL `query.base` + `query.breach.segment`, `recovery`/`no_data` required) and `PUT /api/alerting/v2/action_policies/{id}`. A v2 rule holds no action: an **action policy** matches the rule's `metadata.routing_tags` (+ an optional KQL `matcher.expression`) and runs a workflow. Fixed ids make redeploys and teardown idempotent. Same headers as the classic API.

**Four policies**, all `grouping.mode: per_alert`, `throttle.strategy: on_status_change`:

| Policy id | Matches | Runs |
| --------- | ------- | ---- |
| `{ns}-rca-hitl` | tag `{ns}-hitl` (ch 1-15), `alert_status: active` | `significant_event_notification` |
| `{ns}-rca-auto` | tag `{ns}-auto` (ch 16-20), `alert_status: active` | `significant_event_notification_auto_remediate` |
| `{ns}-case-close` | both tags, `alert_status: inactive` | `significant_event_case_close` |
| `{ns}-nightshift` | both tags, `alert_status: active` | the Nightshift automation's own workflow (below) |

**What the workflow receives** is `inputs.payload`, not `event.*`: `alerts[0].{rule_id, alert_id, alert_status, severity, alert_url, last_event_timestamp, data}` and `rules.<rule_id>.name`. **Rule tags are not in the payload**, so every per-channel value (`error_type`, `remediation_action`, `channel`, `subsystem`, `severity`, `rule_name`) is an `EVAL` column of the rule's query and arrives in `alerts[0].data`. `data` is `{}` on the `recovering` and `inactive` dispatches. A `severity` column also sets the alert's native severity.

**Lifecycle.** A fault goes `pending` -> `active` (~1 min later) -> `recovering` -> `inactive`, and `on_status_change` dispatches each change. `alert_id` is stable across the four and is a new id for each new fault (episode). The `*_serverless.yaml` workflows therefore start from the `active` status only, and a workflow started by an action policy works with only a `manual` trigger.

**Duplicate dispatch.** The dispatcher notifies the same alert status twice, ~5 s apart (`.alert-actions` shows two `notified` records for one `last_series_event_timestamp`). Seen with one policy per alert and with several, with slow and fast workflows, so it is not caused by our policy layout. The RCA workflows would open two cases per fault, so their first step (`claim_alert`) indexes `claim-{alert_id}` into `{ns}-significant-events-audit` and every later step is gated on `steps.claim_alert.output.result == 'created'`; the duplicate gets `updated` and skips. Ids are indexed atomically, so exactly one run wins. The case-close workflow is idempotent on its own (it only closes cases still open).

**Cases.** `POST /api/cases/{id}/comments` with `type: alert`, `alertId: <alert_id>`, `index: ".rule-events"` attaches a v2 alert (`totalAlerts: 1`). `GET /api/cases/alerts/{alert_id}` returns the cases an alert is attached to, which is how `significant_event_case_close_serverless.yaml` finds the case to close. Rule events live in the hidden data stream `.rule-events`.

**Workflow variants.** `elastic_config/workflows/<name>_serverless.yaml` replaces `<name>.yaml` on serverless and is ignored elsewhere (`_generate_workflow_yamls`); the workflow keys in `_workflow_ids` are unchanged. `significant_event_case_close.yaml` (a scheduled poller of the classic rules API) is **not** deployed on serverless: with no classic rule to find, it would treat every alert as recovered and close every open case each minute. `tests/test_universal_alerting.py` checks each serverless notification workflow against its classic file, so edit both together.

**Gotchas.**
- Recreating a rule with the same id while its alert is still `active` resumes that alert series, so the next dispatch is suppressed ("suppressed by throttled policy") until it goes `inactive`. Resolve the channel and wait for `inactive` before re-testing.
- Never delete v2 rules by name-contains: the scenario's Nightshift signal rules (`kind: signal`, titled `"{scenario_name} signal — {name}"`) contain the scenario name. Use `is_scenario_alert_rule` (kind `alert`, the `"{scenario_name}: "` prefix and the `ns` tag, or the legacy `"{scenario_name} CH"` prefix).
- Serverless creates no per-channel significant-event queries (step 12 is skipped); the Universal rules are the only per-channel rules. The Nightshift source still holds the knowledge indicators.

### Nightshift automation (serverless)

The deployer creates **one Nightshift automation per scenario** (`"{scenario_name} Investigation"`, enabled, `reasoningMode: investigate`, daily limit 20, trigger row `ruleNamePattern: "{scenario_name}: "`, from `alert_rule_name_prefix`) that covers all 20 channel rules. The signal titles (`"{scenario_name} signal — ..."`) deliberately do not share that prefix. Code: `nightshift_automation_body`, `nightshift_workflow_yaml`, `_deploy_nightshift_automation` in `deployer_alerting.py`. It is best-effort: if Nightshift is unavailable the step still succeeds and its detail says the automation was not created. Teardown/redeploy delete the automation whose name matches exactly (its backing workflow goes with it); other scenarios' automations and hand-built ones are never touched.

**Why the backing workflow is rewritten.** `POST /internal/nightshift/automations` (`isEnabled` defaults to false; the server binds a service account as `settings.run_as` and creates the backing workflow) generates a workflow with only the classic `alerting.v1.alertStatusChanged` trigger. Measured on serverless (Nov 2026): a Kibana trigger `alerting.alertStatusChanged` exists for universal alerts, but a workflow with it received **no runs** through a full pending -> active -> recovering -> inactive cycle, while policy-started workflows fired normally (events are only published once an integration opts in, and Nightshift's opt-in is not live on that build). So the deployer replaces the generated YAML (`PUT /api/workflows/workflow/{id}`, keeping the generated `run_as`) with a `manual`-trigger version that reads `inputs.payload`, and the `{ns}-nightshift` policy runs it. `nightshift.triggerInvestigation` only works from the automation's *own* workflow ("The automation does not belong to this workflow" otherwise), which is why the policy targets the backing workflow and not a separate one.

**Duplicates.** The dispatcher's duplicate dispatch is absorbed by the workflow's `concurrency` key (`<automation_id>-<alert_id>`, `strategy: drop`): one run succeeds with an `investigationId`, the other shows as `skipped` and does not count toward the daily limit. `GET /internal/nightshift/automations/{id}/runs` lists both (`usedToday`).

**Gotchas.**
- Don't edit the automation in the Nightshift UI after a deploy: an update regenerates the backing workflow from the row config and puts back the classic-only trigger. Redeploy to restore it.
- To re-check whether a newer build delivers universal alert events to workflows: create a throwaway workflow with `triggers: [{type: alerting.alertStatusChanged}]`, fire a chaos channel, and look for executions. If it works, the policy and YAML rewrite can go and the plain automation is enough.
- `nightshift.followUpRecoveredAlert` on that build requires `rule_type_id`; the rewritten workflow doesn't use it.

### Webhook Connector (Legacy)
```
POST /api/actions/connector
{
  "name": "Connector Name",
  "connector_type_id": ".webhook",
  "config": { "url": "...", "method": "post", "headers": {...} },
  "secrets": {}
}
```

---

## Scenario hot reload

Scenarios are discovered from `scenarios/*/scenario.yaml` via [`scenarios/__init__.py`](scenarios/__init__.py). After adding or editing a scenario folder on disk, reload without restarting uvicorn:

- **API:** `POST /api/scenarios/reload` — re-scans the filesystem, returns `{scenarios, added, removed, errors, count}`.
- **UI:** Selector page **Refresh list** button (same endpoint).

Reload updates the selector and the next **Launch** / deploy path (`get_scenario` → `ScenarioContext`). Already-running `ScenarioInstance`s keep their in-memory context until stop/redeploy. Module-level `app.config` (`SERVICES`, `CHANNEL_REGISTRY` for `ACTIVE_SCENARIO`) is not refreshed — multi-deployment launch uses per-instance context instead.

---

## Scenario schema 1.3 — realism and verifiable remediation

`scenario_engine/schema.yaml` `current` is **1.3** (additive; 1.2 scenarios still launch as `outdated_compatible`). The migration's `guidance` is the authoritative summary. Reference scenarios: `scenarios/k8splatform/` ("Kubernetes Platform Operations"; channel 02 is the reference rollback fix, channel 13 the reference fix that sets a new value) and `scenarios/space/` (NOVA-7: a scenario with no Kubernetes, its own `ops.yaml`, and before/during/after telemetry built in the service DSL). Most migrated scenarios have a `tests/_<id>_harness.py` and `tests/test_<id>*.py` that check every channel's before, during and after. `rg -l 'schema_version: .1\.2' scenarios/*/scenario.yaml` lists the bundled scenarios still at 1.2.

### Engine changes that affect every scenario

- **No demo bookkeeping on telemetry.** `BaseService._base_log_attrs` no longer stamps `ops.mission_id`, `ops.phase`, `system.subsystem` or `system.status`. Fault logs carry `error.type`, the channel's `rca_clues` for that service as **log attributes**, and `exception.*` only when `stack_trace` is non-empty; no `chaos.channel`, `chaos.fault_type`, `chaos.callback_url`, `chaos.user_email`, `sensor.type`, `vehicle_section` or `event_name` JSON blob. Cascade logs carry no `cascade.*` attributes; without `cascade_messages` they use a neutral fallback ("upstream dependency {subsystem} returning errors; retrying with backoff"). Infrastructure events no longer get `chaos.channel` / `infrastructure.event`. The DSL's `with_remediation_meta` is accepted but stamps nothing. Trigger metadata is in `{ns}-notify-context` (see Kibana Alerting API).
- **Rule names, signal titles and runbooks** carry no channel number: rules `"{scenario_name}: {name}"` (+ `" (Auto-Remediate)"` for the ops profile's `auto_remediate_channels`, default 16–20), Nightshift trigger `ruleNamePattern: "{scenario_name}: "`, significant-event / signal titles `"{scenario_name} signal — {name}"`, Wiki runbook titles `"Runbook: {scenario_name}: {name}"`.
- **Coherence couplings** in `kubernetes_otel` (pinned-topology path) and scope handling in `host_metrics`; see Generator schema 1.1 below.

### Channel fields (whitelist in `scenario_engine/yaml_scenario.py`)

| Field | Purpose |
|---|---|
| `remediation_command` | One `opsctl <verb> <kind>[/<name>] [-n ns] [--flags]` per line. Rendered in the Wiki runbook; matched by the ops API (below). Required at 1.3 (Check 37). |
| `fault_scope` | `{cluster, node_pool, nodes, az, workloads, namespaces}`. With `k8s_topology`, fault logs come from pods/nodes in scope and only in-scope entities degrade; the runbook states the scope. |
| `infrastructure_events[].offset_seconds` | Negative = backdated relative to the trigger (the cause logged before the first error); positive = held back. Events fire from every service a triggered channel names, before onset, and are forgotten only when the channel resolves. |
| `onset_delay_seconds`, `ramp_seconds` | Symptoms start after the delay (`BaseService._onset_reached`); `kubernetes_otel` ramps impacts in. |
| `service_lag_seconds` | Optional `{service: seconds}`: extra delay for that service only, added to `onset_delay_seconds`, so a dependent shows its symptoms after the component at fault. Gates that service's fault and cascade logs and its `active_channels` / `cascade_channels`. A DSL metric follows with `lag` (this service's total delay per active channel): `min(1, max(0, elapsed.get(N, 0) - lag.get(N, 0)) / 20)`; `all_active` and `elapsed` themselves are not gated. Services named must be affected or cascade services (verifier check 40). |
| `generator_hold_seconds` | Optional `{generator_id: seconds}`: keeps that generator's `generator_impact` applied for that long after the fix (`resolve_active_chaos` also returns fixed channels still inside the hold), so a package stream recovers with the scenario's own metrics instead of snapping to baseline. Keys must be in the channel's `generator_impact` (verifier check 40). Do not set it for event-style generators whose records stop when the fix lands. |
| `cascade_messages` | `{service: [str or {severity, message}]}` per-dependent lines in real log formats. |
| `error_services` | Subset of `affected_services` that emits `error_message`; other affected services emit their `cascade_messages`. |
| `k8s_events` | `{type, reason, object: {kind, name, namespace}, message, component, every_seconds, per_object}`, emitted by the pinned k8s generator for in-scope pods/nodes. |
| `fault_state` | `{generator_id: {state_key: ...}}` values while the fault is active (after onset). |
| `remediation_effects` | `state` (+ `transition_seconds`), `log_events` (one-shot lines after the fix, `offset_seconds` >= 0; a line naming `{actor}` is the fixer's own record and becomes the matching opsctl command's single audit line when the audit format's `match` says so), `steady_attributes` (`{service: {attr: value}}` added to every later **log** of that service; metrics change through the DSL), `log_taper_seconds` (fault lines fade out over this long after a fix), `verification` (`{signal, from, where, field?, expect, within_seconds}`, rendered as a runnable query under "Recovery is confirmed when"). |

**Runtime placeholders** (no `fault_params` key needed; Check 9 and Check 40 accept them): `{self_node}`, `{self_node_ip}`, `{self_az}`, `{self_instance_type}`, `{self_instance_id}`, `{self_cluster}`, `{self_pod}`, `{self_pod_ip}`, `{node_count}`, `{cluster_name}`, `{pool_<name>_count}`, `{pool_<name>_others_count}` (dashes → underscores), `{klog_time}`, `{nginx_time}`, `{iso_now}`, `{epoch_now}`. The identity and count placeholders need `k8s_topology`; backdated events format time placeholders at their own timestamp.

### `k8s_topology` (scenario level)

`generator_engine/platform_topology.py` turns the block into a deterministic model per namespace: clusters (`vpc_cidr`, `service_cidr`, `kube_dns_ip`, `node_name_format`, `subnets` per AZ), node pools (`count`, `instance_types`, `cpu`, `memory_gib`, `os_image`, `kubelet_version`, `capacity_type`, `arch`, `taints`, pinned `nodes`), workloads (`kind`, `namespace`, `service`, `node_pool`, `replicas`, `image`, requests/limits, `cpu_util`/`memory_util`, `hpa`, `pvc`, `tolerations`, `placement`) and pods with IPs from their node's subnet. `apply_state` derives a new model from state overrides; `effective_platform(base, controller.get_platform_state(), now)` layers applied fixes (oldest first, with transition progress) and active fault state. The k8s generator, service log identity, `host_metrics` scope and runtime placeholders all read the same model, so node counts, names and IPs agree across logs and metrics. Scenarios without the block keep `infra_topology`.

### Service DSL additions (`app/services/telemetry_dsl.py`)

- `when: "<expr>"` on any step (e.g. `when: "13 in all_active"`).
- `scope:` on a `log` step narrows the pod/node identity like a `fault_scope`.
- Service-level `log_identity: pod | node | cluster` (default `pod`) and `log_identity_pools: [...]`: with `k8s_topology`, each record takes a real pod's (or node's, or only the cluster's) resource attributes.
- Expression env adds `all_active`, `elapsed` (`{ch: seconds since trigger}`), `fixed_channels`, `since_fix` (`{ch: seconds since the fix landed}`), `applied` (`{"kind/name": {flag: value, "_verb": verb}}`, the latest applied opsctl flags per target, for any command), `pod_ips` (`{workload: [ip]}`), `node_names`, `klog_time`, `iso_now`, `epoch_now`.
- **Before / during / after.** A channel's signal reads three ways, fault first: `rand.uniform(150, 195) if 2 in all_active else (267 - 95 * (1 - min(1, since_fix.get(2, 0) / 60)) if 2 in fixed_channels else <baseline>)`. Ramp in with `elapsed`, converge with `since_fix`, show the new configuration (active unit, firmware) as a log attribute keyed on `fixed_channels` or `applied`. Nightshift needs the deviation to find the fault and the convergence to confirm the fix; without them a 1.2 scenario's metrics look the same in all three phases.
- **The before phase cannot see a backdated cause.** Status lines keep showing the old configuration until the trigger, so a cause event backdated further than a reload or rollout (about 120 s) contradicts them: the change record says D2, the status lines of the last 20 minutes say D8. Backdate further only when the change leaves the status lines alone (an issuer change that matters at the next renewal). For a cause that takes time to bite, put it near the trigger and set `onset_delay_seconds`; `all_active` and `elapsed` are not gated by onset, so the DSL can show the build-up (`scenarios/telecom/` channel 03: a 60 s replica restart, then errors).
- **Drain a backlog from its peak.** A counter with `when: "N in all_active"` and `by: {expr: "live - _peak"}` holds the last value while faulted; after the fix the queue drains from `_peak` at the consumer's rate, with a typical fallback when `_peak` is 0 (a fresh instance). See `scenarios/telecom/services/bss-billing.yaml`.
- Each cycle a service emits the infrastructure events of every triggered channel that names it and drains queued fix events (`emit_pending_fix_events`).

### Platform state and the ops API

`ChaosController` (`app/chaos/controller.py`) keeps post-remediation state per deployment (persisted through the store):

- `apply_remediation_effects(ch)` records `{channel, state, applied_at, transition_seconds}` and queues `log_events`. `resolve()` calls it on every path except auto-expiry (`apply_effects=True` by default).
- `get_platform_state()` → `{"fixes": [...], "faults": [{channel, state, triggered_at, onset_at}]}` (fault rows from `fault_state` of active channels).
- `get_fixed_channels()`, `drain_events(service)`, `queue_event(service, body, ...)`, `get_channel_elapsed(ch)`, `get_channel_triggered_at(ch)`, `reset_platform_state()`.
- Re-triggering a channel drops its earlier fix, so the demo repeats from the same baseline.

`app/ops.py` is the operations API behind `opsctl`. It holds no scenario knowledge: every scenario-specific part comes from the scenario's **ops profile** (next section).

- `GET /api/ops/profile[?deployment_id=]` — the running scenario's banner, grammar, verbs (summary, example), `auto_remediate_channels` and telemetry `guide`. `opsctl --help`, `opsctl <verb> --help` and `opsctl guide` render it. With no id while several deployments run, it returns the neutral profile plus `ambiguous: true` and `contexts` (`[{name, description}]`), and opsctl prints a notice instead of passing the neutral verbs off as the scenario's.
- `GET /api/ops/actions` — verbs and grammar of the running scenario.
- `POST /api/ops/actions` `{argv | command, dry_run?, deployment_id?}` — a dry run returns `planned` (the verb's `plan` lines); an applied command gets a `chg-xxxxxxxx` change id and one audit record, rendered from the profile's audit format, on the profile's `audit.service` (or the scenario's first service), naming `user=opsctl/claude-code`. The profile's `side_effects` follow, and the change lands in telemetry through `state_changes` / generator `ops_bindings` and the DSL's `applied`. A command matches a `remediation_command` line when verb, target and namespace are equal and every flag on the line is present with an equal value. When all lines of an active channel have matched (in any order, while it stays active), the channel resolves and its `remediation_effects` apply. The response never says whether the change fixed anything; the caller verifies in telemetry. Wrong commands (a restart instead of the rollback) are audited and change nothing. Every response carries `context` (the deployment id).
- **Contexts.** opsctl calls a deployment a *context* (its name is the deployment id, which is the scenario id). The deployment for a `POST /api/ops/actions` is, in order: `deployment_id`; a `--context <name>` inside the command (stripped before parsing, so runbook text copied into the API works); the only deployment; else `ops.resolve_deployment`, which keeps the deployments whose profile parses the command, then picks the single one where it matches a remediation line of an unfixed channel, else the single one that accepts it. Anything else is a 400 with `contexts` and nothing is applied. An unknown context is a 404 with `contexts`. Wiki runbooks render every command as `opsctl --context <scenario_id> ...` (`deployer_kb._remediation_fact`); `remediation_command` in the channel YAML stays without it.
- `POST /api/ops/reset` — forget every applied fix and match progress.

### Ops profile (`scenarios/<id>/ops.yaml`, `app/ops_profile.py`)

What opsctl looks like for one scenario is data, so a scenario folder exported and imported elsewhere brings its operations with it, like its channels. A profile is built from engine presets (`app/ops_presets/*.yaml`, scenario-neutral: `neutral` (always first), `kubernetes`, `aws-cloudtrail`, `gcp-audit`, `azure-activity`), in `extends` order, then the scenario's `ops.yaml`. Mappings merge key by key (`null` removes a key), `side_effects` / `state_changes` concatenate, anything else replaces. A scenario without `ops.yaml` gets `neutral`.

| Key | Purpose |
|---|---|
| `extends` | presets to build on, e.g. `[kubernetes, aws-cloudtrail]` |
| `banner`, `namespaces` | `opsctl --help` text; whether `-n` is meaningful |
| `actors` | `{default, auto}`: who a Chaos UI resolve and the auto-remediation workflow name as `{actor}` (opsctl is always `opsctl/claude-code`) |
| `auto_remediate_channels` | channels the workflow fixes on its own (default `[16..20]`): rule-name suffix, routing tag, KB approval mode, remediation-guide ranges |
| `verbs` | `{verb: {summary, example, describe, plan, audit_verb}}`; add any verb, `null` removes a preset one |
| `kinds` | `{kind: {aliases, audit, plural, group, display, cloudtrail, gcp, azure, params}}` (`gcp` and `azure` map a kind to Cloud Audit / Activity Log fields, see the `gcp-audit` and `azure-activity` presets; reference `scenarios/gcp/ops.yaml`) |
| `flags` | `{aliases, switches}` |
| `vars` | expressions evaluated per command (in order) for the templates |
| `audit` | `{service: [candidates], default: <format>, formats: {name: {vars, body, attributes, params, params_prefix, match: {prefix, tokens}}}}` |
| `side_effects` | extra records after a command: `{when, verbs, kinds, service, severity, body, attributes, delay_seconds}` |
| `state_changes` | `{verbs, kinds, when, generator, state: {"<state_key>.<path>": "<template>"}, transition_seconds}`: generator state an applied command sets (keys in the generator's `state_keys`) |
| `runbook` | `{scope_note, recovery_note, audit_label}` phrases the Wiki runbook uses |
| `guide` | Markdown (or `{section: markdown}`) shown by `opsctl guide`: where the scenario's telemetry is |

Templates use `{key}` (dotted: `{flags.to-revision}`, `{kind_info.plural}`) and `{=expr}` (`app/services/expr.py` safe expressions) over the command context: `command`, `verb`, `kind`, `name`, `target`, `namespace`, `flags`, `settings`, `actor`, `change_id`, `account_id`, `describe`, `ref`, `iso_now`, `klog_time`, `flag(name)`, `flag_list(name)`, `kind_info`, `verb_info`, plus `vars`. `describe` / `plan` take a template or a list of `{when, text|lines}` cases. A channel's `{actor}` log line replaces the generic record when the format's `match` holds: the body starts with `prefix` and contains every rendered token whose placeholders are non-empty (kube audit: `resource=`, `namespace=`, `name=`; CloudTrail: `eventName=`; neutral and space: the target, e.g. `firmware/pms-reg-a`).

Generators declare how commands change their state with `SPEC.ops_bindings`: rules like `state_changes`, or a callable `(scenario, cmd) -> (state, transition_seconds)` (`kubernetes_otel`: workload resources/image/replicas, PVC size, node-group instance types).

**platform-ops skill.** `claude-skills/platform-ops/` (`SKILL.md`, `bin/opsctl`) is copied to `/root/.claude/skills/platform-ops/` by the Dockerfile (with `/usr/local/bin/opsctl` linked to it) and refreshed on every boot by `entrypoint.sh`, which also adds a "Platform operations" section to the generated `CLAUDE.md`. The skill is scenario-neutral; `opsctl guide` supplies the running scenario's telemetry notes. Procedure: read the recommendation or runbook, `opsctl plan` each command, apply in order and record change ids, wait the transition time, verify the "Recovery is confirmed when" signals in telemetry, report. `opsctl` talks to `OPSCTL_API` (default `http://localhost:8080`). `--context <name>` (any position) or `OPSCTL_CONTEXT` (legacy: `OPSCTL_DEPLOYMENT`) picks the deployment; `opsctl contexts` lists them (`GET /api/deployments`); plan and apply output names the context.

### Verifier checks 37–44 (`check_schema_13`, only for schema >= 1.3)

| Check | Rule | Level |
|---|---|---|
| 37 | `remediation_command` present; each line `opsctl <verb> <target> ...` with a verb the scenario's ops profile defines, and it parses | error |
| 38 | `fault_state` / `remediation_effects.state` name enabled generators, their `SPEC.state_keys`, and workloads / pools in `k8s_topology` | error |
| 39 | `fault_scope` names exist in `k8s_topology` (nodes may be added by the channel's state); missing scope | error; warning |
| 40 | `error_services` ⊆ `affected_services`; `cascade_messages` keys are cascade services or affected services outside `error_services`; placeholders are fault_params or runtime values | error |
| 41 | `remediation_effects.verification` present, entries with `signal`, `expect` and a `from` index (a metrics-generic or Kubernetes index, `logs.otel.<ns>`, or an AWS package stream `metrics-aws.<package>.otel-*` read through the backticked CloudWatch field `` `metrics.amazonaws.com/AWS/<Namespace>/<MetricName>` `` with `Namespace` / `MetricName` / `stat` filters); `/` fields backticked; numeric `k8s.*` with the `metrics.` prefix. Warnings: a `metrics.<name>` (metrics-generic) no service emits, a log `attributes.<key>` nothing sets | error; warning |
| 42 | an `infrastructure_events` entry precedes the symptoms | warning |
| 43 | coherence: Pending pods need a reason in `k8s_events` or `cascade_messages`; `node_not_ready` needs nodes or a pool in `fault_scope` | warning |
| 44 | `error_type` contains no quote characters | error |

Check 45 (`check_ops_profile`, any schema, when `ops.yaml` exists): known keys, shipped presets in `extends`, verbs with `summary` and `example`, known template placeholders, `audit.default` / kind formats defined, `audit.service` and side-effect services exist, `auto_remediate_channels` are channels, `state_changes` name enabled generators and their `state_keys`; warning when there is no `guide`.

Also: Check 9 accepts runtime placeholders, and Check 31 (no trace entry service in `affected_services`) is a warning instead of an error for a 1.3 channel with a `fault_scope`.

### Generator schema 1.1 (`generator_engine/schema.yaml`)

New `GeneratorSpec` fields (`generator_engine/spec.py`): `state_keys` (`{key: {type, doc}}` — config-like values `fault_state` / `remediation_effects.state.<id>` may set; they persist after the fix; Check 38 rejects undeclared keys), `scope_aware` (honours `fault_scope`), `coherence` (documented couplings, so a channel need not set both sides). 1.1 guidance: read state through `get_platform_state()` / `effective_platform`, honour scope, honour onset/ramp via `get_channel_elapsed()`, couple signals, never emit `chaos.*`. At 1.1 today: `kubernetes_otel` (`state_keys` workloads / node_pools / remove_nodes / cluster; pinned path in `generators/kubernetes_otel/pinned.py`) and `host_metrics` (`scope_aware`); the rest are 1.0 and still launch.

---

## General Lessons

1. **Search docs before trial-and-error** — API schemas aren't always intuitive; check official docs and GitHub issues first
2. **Export to learn format** — When import fails, export existing objects to see what Kibana expects (migration versions, field naming)
3. **Serverless != self-managed** — Many Kibana APIs are disabled on serverless; always test against the actual cluster
4. **Migration versions matter** — Kibana saved objects need `coreMigrationVersion` and `typeMigrationVersion` for proper import, especially with complex embedded content like Lens panels
5. **Test incrementally** — When debugging 500 errors, strip down to minimal reproducer and add fields back one at a time
6. **`x-elastic-internal-origin: kibana`** — Required header for pre-GA internal Kibana APIs (Workflows, etc.). Without it, routes return "exists but not available with current configuration"
7. **Bulk indexing large payloads** — Use `--data-binary @file` instead of `-d "$VARIABLE"` to avoid shell "Argument list too long" errors
8. **OTLP field paths are NOT intuitive** — Always verify with `_field_caps` against actual ES data before writing ESQL queries, dashboards, or KQL filters
9. **Lens format is fragile** — Missing a single field like `incompleteColumns: {}` causes cryptic JS errors; always use a generator script or export a working panel as reference
10. **Kibana API from shell** — The `source .env && curl` pattern often fails to load vars when piped; use `export $(grep -E '^[A-Za-z_]' .env | xargs)` or hardcode the URL. Also prefer writing curl output to a temp file, then parsing with a separate Python script, rather than piping inline — multiline heredoc Python inside `$()` is fragile with escaping
11. **Data views must exist before dashboard import** — If a Lens panel references data view ID `logs-*`, that data view must exist in Kibana. Create it via `POST /api/data_views/data_view` before importing the dashboard. After import, users may need to refresh the browser for Kibana to pick up new data view fields
12. **`ai.agent` context window overflow** — The workflow engine passes ALL accumulated step outputs as context to `ai.agent` steps. OTLP log documents are large (passthrough attributes in `_source`). If `elasticsearch.search` steps return full docs, the combined context can exceed the model's max input length: `"Input is too long for requested model"` (error from inference entity `.rainbow-sprinkles-elastic`). **Fix:** Always use `_source` filtering and small `size` in search steps that precede `ai.agent` steps
13. **`ai.agent` agent-id placement** — The `agent-id` for `ai.agent` steps MUST be at the **step level** (like `connector-id`), NOT inside `with`. If placed inside `with` (as `agent_id` or `agentId`), the workflow engine silently strips it
14. **Workflow `data.set` variable access** — Variables set by `data.set` inside an `if` step's nested branches are NOT accessible via the parent step name. `{{ steps.parent_if_step.output.var }}` resolves to empty. Use `{{ inputs.field }}` directly or `{{ steps.nested_set_step.output.var }}` instead
15. **Workflow execution API** — `GET /api/workflows/executions/{executionId}` gets details (status, error, startedAt, finishedAt). The `history` field on the workflow object only shows completed runs
16. **OTel CPU state names** — Use `wait` not `iowait` for I/O wait CPU state. The OTel standard CPU states are: `user`, `system`, `idle`, `wait`, `nice`, `interrupt`, `softirq`, `steal`. Elastic Infrastructure UI dashboards filter by these exact names
17. **Passthrough mapping on `logs` stream** — OTLP `attributes.*` and most `resource.attributes.*` use passthrough mapping (stored in `_source` but NOT indexed). Only `body.text`, `severity_text`, `service.name`, `resource.attributes.service.name`, `host.name`, `@timestamp` are indexed. Use `body.text LIKE "*ErrorType*"` for ES|QL, `body.text: "ErrorType"` for KQL, and `match`/`match_phrase` on `body.text` for query DSL
18. **AI agent body vs body.text bug** — The AI agent (LLM) will construct ES|QL queries using `body` instead of `body.text`, causing `verification_exception: Unknown column [body]`. To prevent this: (a) add a prominent `## CRITICAL: Field Names` warning block in the agent system prompt, (b) add `body.text (NOT body)` warnings to every ES|QL tool description, (c) add validation in `validate.sh` to check deployed agent instructions and tool descriptions contain `body.text` warnings. This is a recurring issue because `body` seems natural but the OTLP mapping creates `body.text` as the actual indexed text field
19. **Agent PUT does not update instructions reliably** — When updating an existing agent via `PUT /api/agent_builder/agents/{id}`, the `configuration.instructions` field may be silently truncated. Always DELETE + POST to recreate the agent when updating the system prompt
20. **Tool type changes require DELETE before POST** — `PUT /api/agent_builder/tools/{id}` cannot change the `type` field (returns 400 if included). To change a tool's type (e.g., `esql` → `workflow`), you must DELETE the old tool first, then POST the new one. Use a `create_tool` pattern that always deletes before creating
21. **`index_search` tool pattern — use exact stream name** — Set `configuration.pattern` to `"logs"` (the exact data stream name), NOT `"logs*"` or `"logs-*"`. A wildcard pattern like `logs*` causes the agent to search across unrelated indices (nginx, mysql, generic logs) that contain no mission telemetry, wasting tool calls and confusing the LLM with irrelevant results
22. **Alert-triggered workflows use `event.*` namespace** — When a workflow has `type: alert` trigger and is invoked by the `.workflows` system connector, the alert context is available via the `event.*` namespace: `event.rule.name`, `event.rule.tags[0]`, `event.rule.tags[1]`, `event.alerts[0].kibana.alert.*`, `event.spaceId`. This is NOT `inputs.*` — the `event.*` namespace is the raw alert context document
23. **`inputs.*` from alert connector resolves BLANK everywhere** — When an alert rule fires a workflow via the `.workflows` connector with `subActionParams.inputs`, those inputs resolve to **empty strings** in ALL workflow step contexts: `elasticsearch.search` query fields, `console` messages, `email` subject/message/to, `http` body, etc. Do NOT rely on `inputs.*` in alert-triggered workflows. Use `event.*` namespace instead (e.g., `event.rule.tags[1]` for error type, `event.rule.name` for rule name)
24. **Having an `inputs:` schema may block alert context** — If an alert-triggered workflow defines an `inputs:` schema, it may filter/block the raw alert context document. For workflows that only need alert context (not manual inputs), remove the `inputs:` block entirely and use only `event.*` for all data access
25. **Static JS cache-busting** — The chaos UI `index.html` references `app.js` with a `?v=N` query param (e.g. `<script src="/chaos/static/app.js?v=3">`). Browsers cache this aggressively. Whenever `app.js` is modified, bump the version number in `index.html` so users get the updated file without needing a hard refresh
26. **Case teardown uses namespace tag, not title** — `_cleanup_cases` in `deployer.py` deletes cases by querying `tags: ns` (the namespace tag e.g. `"nova7"`), not by matching the case title. Case title changes (e.g. removing the `RCA:` prefix) do not affect teardown correctness as long as the `"__NS__"` tag is still included in the workflow's `create_case` step
27. **Workflow `if` conditions use KQL dot paths, NOT `{{ }}` templates** — The `condition` field in workflow steps uses KQL syntax with literal dot paths as field names. **CORRECT:** `condition: "inputs.severity : critical"`. **WRONG:** `condition: "{{ inputs.severity }} : critical"` (template substitution replaces the value, then KQL interprets the value as a field name → always false). For array access in conditions, use `.0.` instead of `[0]`: `condition: "steps.set_data.output.var.0.email : *@*"`
28. **`elasticsearch.search` schema — `aggs`, `_source`, `sort`, `exists`, `match_phrase` all NOT allowed** — The workflow schema for `elasticsearch.search` steps only allows `index`, `size`, and `query` with basic query types (`match`, `term`, `range`, `bool`). Including `sort` → `Valid: false`. Including `match_phrase` → `Valid: false` (shows as "Untitled workflow"). Including `aggs` → validation warnings. Including `_source` → rejected. Including `exists` query → `Valid: false`. **Preferred workaround:** Use `elasticsearch.esql.query` with `KQL()` function instead — e.g. `FROM logs,logs.* | WHERE KQL("body.text: \"ErrorType\" AND severity_text: \"ERROR\"") | KEEP @timestamp`. For counts: `| STATS total = COUNT(*)`. Output format: `{columns: [...], values: [[...]]}` — access via `steps.X.output.values[row][col]`
29. **`elastic-cloud-email` system email connector** — Pre-configured email connector on Elastic Cloud serverless. Use `connector-id: elastic-cloud-email` in email steps. Sends from `noreply@alerts.elastic.co`. Returns `{accepted: [...], rejected: [...], response: "250 2.0.0 Ok: queued"}`. Note: `Elastic-Cloud-SMTP` is a hosted-deployment connector name and does not exist on serverless — using it fails with "Email connector UUID ... not found"
30. **Trigger metadata lives in `{ns}-notify-context`, not on log records** — Fault logs used to carry `{"callback_url", "user_email", "deployment_id"}` as an `event_name` JSON blob (and `chaos.callback_url` / `chaos.user_email` attributes). No real component emits those, so they are gone. `Instance._record_notify_context` writes one document per trigger to `{ns}-notify-context` (`error_type`, `user_email`, `callback_url`, `@timestamp`; no channel number or deployment id, since Nightshift can read the index); the notification workflows' `enrich_context` step reads the latest one for the alert's fault code with `FROM __NS__-notify-context | WHERE error_type == "{{ event.rule.tags[1] }}" | SORT @timestamp DESC | KEEP user_email | LIMIT 1` (serverless: `inputs.payload.alerts[0].data.error_type`). Filtering by `error_type` matters: each channel can be triggered by a different person. The index has an explicit mapping so `SORT` works before the first document arrives
31. **Parameterized ES|QL tools — `?param` syntax** — Agent Builder `esql` tools support named parameters using ES|QL's native `?param_name` (for values) and `??param_name` (for identifiers/field names). Define params in `configuration.params` with `{description, type, optional}`. The Agent Builder auto-generates a JSON Schema from params for the LLM. **CRITICAL:** `CONCAT("*", ?param, "*")` does NOT pass validation — use `LIKE ?param` and instruct the LLM in the param description to include wildcards (e.g., `"Wrap in asterisks: *FuelPressureException*"`). `== ?param` works for exact string matching. Refs: https://www.elastic.co/docs/reference/query-languages/esql/esql-rest#esql-rest-params , https://github.com/elastic/elasticsearch/pull/122459
32. **Prefer parameterized esql tools over `index_search` for logs** — `index_search` lets the LLM auto-generate ES|QL queries, which consistently fails: uses `message` instead of `body.text`, `FROM logs` instead of `FROM logs,logs.*`, `resource.attributes.service.name` instead of `service.name`, `MATCH()` instead of `LIKE`. Parameterized `esql` tools bake in correct field names and query patterns — the LLM only provides parameter values, eliminating 3-4 wasted tool calls per investigation
33. **`elasticsearch.esql.query` step — preferred for text search in workflows** — Use `elasticsearch.esql.query` instead of `elasticsearch.search` when you need `match_phrase`, `sort`, or other schema-restricted features. Key patterns: (a) Use `FROM logs,logs.*` to include sub-streams. (b) Use `KQL()` function for text matching: `WHERE KQL("body.text: \"ErrorType\" AND severity_text: \"ERROR\"")`. (c) Output is `{columns: [{name, type}], values: [[row1], [row2]]}`. (d) Access values positionally: `steps.X.output.values[0][0]` for first row, first column. (e) Column order matches `KEEP` clause. (f) `format: json` is required in `with` block
34. **Alert rule tags for workflow data passing** — Since `inputs.*` is blank in alert-triggered workflows, encode key data in alert rule tags. Example: `tags: ["nova7", "FuelPressureException"]` → access in workflow as `event.rule.tags[1]`. Keep tags minimal (prefix + error_type) for reliable array index access
35. **`DELETE /api/cases` fails with a single case ID — duplicate the param as a workaround** — Kibana's query string parser (`qs`) treats `?ids=abc` as a plain string and fails schema validation with `"expected value of type [array] but got [string]"`. Repeated keys (`?ids=abc&ids=def`) are parsed as an array, so multiple cases work fine. Bracket notation (`?ids[0]=abc`) is NOT supported — `ids` becomes `undefined` (`"expected value of type [array] but got [undefined]"`). JSON request bodies are NOT read on DELETE. **Fix:** duplicate the single ID so it is sent twice: `ids * 2 if len(ids) == 1 else ids` → `?ids=abc&ids=abc`. The `qs` parser produces `['abc', 'abc']` (an array), passing validation; Kibana deduplicates and deletes the case once.

36. **Agent Builder conversations can be deleted via API; filter by `agent_id` for teardown** — `GET /api/agent_builder/conversations?agent_id={agent_id}` returns all conversations for a specific agent. `DELETE /api/agent_builder/conversations/{conversation_id}` deletes one (requires `kbn-xsrf: true`; returns `{"success": true}`). Filtering by `agent_id` is more reliable than title matching — it captures all conversations regardless of title without false positives. `_cleanup_agent` in `deployer_agent.py` calls `_cleanup_conversations` first (before deleting the agent) and returns the count for the teardown progress step detail.

37. **Kibana Advanced Settings — use `/api/kibana/settings`, not `/internal/kibana/settings`** — Settings visible in Stack Management > Advanced Settings (e.g. `agentBuilder:experimentalFeatures`, `aiAssistant:preferredChatExperience`) must be set via `POST /api/kibana/settings` with `{"changes": {"setting_key": value}}`. The `/internal/kibana/settings` endpoint exists but silently does not apply these user-facing settings — the change appears to succeed (HTTP 200) but the UI setting remains unchanged. Always use the public endpoint for Advanced Settings. Note: `observability:streamsEnableSignificantEvents` was an Advanced Setting but was removed in Kibana 9.6 — the gate became `feature_flags.overrides.streams.significantEventsAvailable`, and as of kibana#292333 (merged 2026-09-22) it is now `feature_flags.overrides.nightshift.enabled`. Keep both keys set during the transition so the demo works on builds from before and after the PR. Both are set dynamically via `PUT /internal/core/_settings` (requires `coreApp.allowDynamicConfigOverrides: true`). **Stack-generation split:** this is why the deployer branches on `_stack_generation()` (`deployer.py`: `"9.5"`, `"9.6"` or `"serverless"`). Version-specific code lives in `*_95` / `*_96` / `*_serverless` methods behind a dispatcher (`_enable_stack_gates` in `deployer_platform.py`, `_deploy_significant_events` in `deployer_streams.py`) and in the `_PLAN_LINES_{COMMON,95,96}` constants. On 9.5 both gates are uiSettings set via `/api/kibana/settings` and significant events use `queries/_bulk`; on 9.6 they are feature flags plus query streams (`PUT /api/streams/{child}/_query`, `FROM $.{stream}`). Serverless can't set the flags, so it only tries the query-streams uiSetting and uses the 9.6 creation path. `grep -n "\[9.5\]"` lists everything to delete when 9.5 support is dropped.

38. **`ai.agent` step-level `conversation-id` field is ignored — but the `with.conversation_id` input works** — Placing `conversation-id` at the **step level** on an `ai.agent` step is NOT honored; the workflow engine silently strips it and spawns a brand-new conversation. The correct way to continue a conversation from an `ai.agent` step is `conversation_id` **inside `with:`** — this was previously (incorrectly) documented here as unsupported. Starting a new conversation still uses top-level `create-conversation: true`.

39. **`run_rca` uses `ai.agent`, not the `kibana.request` escape hatch** — Both notification workflows now start the RCA with a typed `ai.agent` step (agent-id at step level, `create-conversation: true`, prompt in `with.message`), because `kibana.request` to `/api/agent_builder/converse` returns an untyped HTTP body that the Workflows editor cannot validate (`steps.run_rca.output.*` always shows "type is unknown"). Output fields on `ai.agent` are `output.message` and `output.conversation_id` (NOT `output.response.message` — that path only existed on the raw `/converse` response). **Do not nest `ai.agent` (or `data.set` + `json_parse`) under a `type: if` step** — the editor still reports those nested outputs as unknown. Gate with a step-level `if: "${{ event.alerts[0].kibana.alert.action_group != 'recovered' }}"` so the step stays top-level. Read `user_email` with ES|QL from `__NS__-notify-context` rather than `data.set`/`json_parse`. The YAML templates use `__SONNET_CONNECTOR_ID__` and `__HAIKU_CONNECTOR_ID__` placeholders on their `ai.agent` steps. At deploy time `_resolve_llm_connector_ids` in `deployer_workflows.py` queries `GET /api/actions/connectors` and substitutes the id of a matching Claude connector (exact id/name match first, then substring match on `claude`+`sonnet`/`haiku`). **When no matching connector exists** (e.g. on-prem stacks without a Cloud-preconfigured Claude connector) the deployer removes the `connector-id:` line entirely so the step runs on whatever default LLM connector the deployment has configured, rather than pinning a non-existent connector. This means you should never hard-code the connector ids in the YAML templates — keep the placeholders so the deployer can handle both cases. `run_rca` timeout is 15m with 2 retries; the title step is 2m with exponential retry.

    ```yaml
    - name: run_rca
      type: ai.agent
      agent-id: __AGENT_ID__
      connector-id: "__SONNET_CONNECTOR_ID__"
      create-conversation: true
      timeout: 15m
      with:
        message: "Your prompt here"
    ```

    `create_case_title` is a second top-level `ai.agent` step **before** `create_case`. `attach_alert_to_case` must still be the first step after `create_case`.

    `request_remediation` (the next agent turn, which invokes the `remediation_action` workflow tool) intentionally stays on `kibana.request` to `/api/agent_builder/converse`, continuing the `ai.agent`-created conversation via `conversation_id: "{{ steps.run_rca.output.conversation_id }}"` in the body. This mixed pattern (typed step creates the conversation, `/converse` continues it) is deliberate — `request_remediation`'s own output (the tool-invocation result) isn't referenced downstream, so there's no validation benefit to migrating it, and leaving it as-is avoids touching the proven `waitForInput`/HITL approval flow:

    ```yaml
    - name: request_remediation
      type: kibana.request
      with:
        method: POST
        path: "/api/agent_builder/converse"
        headers:
          kbn-xsrf: "true"
        body:
          agent_id: __AGENT_ID__
          conversation_id: "{{ steps.run_rca.output.conversation_id }}"
          input: "Follow-up message"
      timeout: 30m
    ```

40. **Case steps migrated `kibana.*` → `cases.*` (9.4)** — `kibana.createCaseDefaultSpace` and `kibana.updateCase` are deprecated aliases in 9.4.2; the Workflows editor flags them and their outputs are untyped. Use `cases.createCase` (output at `steps.X.output.case.id`, NOT `output.id`) and `cases.closeCase` (takes `case_id`; `version` is optional — no need to GET-refetch the case first to read its version). `cases.findCases` replaces raw `kibana.request` GET to `/api/cases/_find` (typed `output.cases[]`), and `cases.addComment` (`case_id` + `comment`) replaces raw POST to `/api/cases/{id}/comments`. `attach_alert_to_case` (gotcha #42) stays on `kibana.request` — there's no typed `cases.addAlerts`-equivalent step in use here yet.

41. **HITL vs auto-remediate both call `remediation_action`** — HITL asks the agent to invoke the workflow tool with `approval_mode: required` (the default for direct/agent calls). Auto-remediate asks the agent to invoke the **same** tool with `approval_mode: skip` and `dry_run: false`. On Kibana 9.5, workflow tool schemas are empty unless `inputs` live under `triggers: [{ type: manual, inputs: [...] }]` ([kibana#269992](https://github.com/elastic/kibana/issues/269992)) — root-level `inputs:` must not be used. Workflow `if` conditions must use string KQL on `inputs.approval_mode` (booleans do not match reliably). After Agent Builder resume, `waitForInput` stores the payload under `steps.*.output.response` (e.g. `output.response.approved`); HITL deny checks `output.response.approved : false` and queues on the else (approve) path.

42. **`attach_alert_to_case` must run immediately after `create_case`** — HTTP 400 "Alert cannot be attached to a closed case" occurs if this step runs after the case has already been closed by another step (e.g. `close_case` in the auto-remediate workflow, or via the `remediation_action` workflow tool). Place `attach_alert_to_case` as the very first step after `create_case`, before any AI agent calls, remediation steps, or case-management steps.

43. **Dashboard panel data view ID must exactly match the deployed data view ID** — Lens by-value panels embed `{"id": "<data_view_id>", "type": "index-pattern"}` references inside `embeddableConfig.attributes.references`. Kibana resolves these at render time. If the ID in the generated NDJSON does not match an existing data view, Kibana silently omits the affected panels — the dashboard imports successfully with HTTP 200 and no logged errors, but panels that use the missing data view are blank. When changing a data view ID (e.g. from `"logs*"` to `"logs.otel.gaming"`), the dashboard generator must be updated in the same change. In `generate_exec_dashboard.py`, the local variable `DATA_VIEW_ID_LOGS = f"logs.otel.{namespace}"` at the top of `_build_dashboard_ndjson()` ensures the generated references always match what `deployer_views.py` actually creates.

44. **Scope all ES|QL queries to the namespace child stream, not the root stream** — All ES|QL queries in agent tools, workflows, dashboards, and significant events should use `FROM logs.otel.{ns},logs.otel.{ns}.*` (e.g. `logs.otel.gaming,logs.otel.gaming.*`), not `FROM logs.otel,logs.otel.*`. The child stream is created by forking `logs.otel` on deployment and contains only that scenario's logs. Querying the root stream in a multi-scenario environment returns data from all scenarios. `app/telemetry.py` remains pointed at `logs.otel` for OTLP ingestion — the fork routing is server-side and transparent to the sender. A parallel `logs.ecs.{ns}` child stream is also created for ECS-formatted logs (backfilled at deploy time by `deployer_backfill.py`); it follows the same per-namespace fork pattern.

45. **All scenario-specific data belongs in the scenario's own folder** — Every property that varies by scenario (display text, KPI fields, service names, thresholds, etc.) lives in `scenarios/<id>/scenario.yaml`, `channels/*.yaml`, and `services/*.yaml`. No Python files live inside a scenario folder. The deployer and agent code reach scenario data through `scenario.<property>` — never branch on `scenario.scenario_id` in shared code. This keeps all scenario content co-located and ensures adding a new scenario requires changes only in `scenarios/<new_id>/`.

46. **Three deployer mixins at steps 16, 18, and 20–21** — `deployer_backfill.py` (step 16) backfills ECS-formatted logs into `logs.ecs.{ns}`. `deployer_aiops.py` (step 18) creates ML jobs for log rate analysis and message categorization on `logs.otel.{ns}`. `deployer_integrations.py` (steps 20–21, last) installs OTel content packages from the Fleet registry after the rest of the stack is up (Fleet can take minutes on Serverless).

47. **Create workflow audit/queue indices at deploy, before posting YAML** — The Workflows editor treats a missing `elasticsearch.index` target as an error ("No indices, aliases, or data streams currently match `{ns}-…`") even though the step would auto-create the index at runtime. `_ensure_workflow_indices` in `deployer_workflows.py` PUTs `{ns}-significant-events-audit`, `{ns}-remediation-audit`, `{ns}-escalation-audit`, `{ns}-remediation-queue`, and `{ns}-daily-report-audit` during workflow deploy. Teardown already deletes the same list (`WORKFLOW_INDEX_SUFFIXES` in `deployer_base.py`).

48. **`elasticsearch.search` in workflows must target `logs.otel.__NS__`, not `logs`** — There is no data stream named `logs`. Scenario telemetry lives on `logs.otel.{ns}`. A hardcoded `index: "logs"` fails editor validation and would search the wrong place at runtime. Same rule as gotcha #44 for ES|QL.

49. **Daily Update Report `agent-id` is `__AGENT_ID__`** — That placeholder becomes the scenario agent (e.g. `gcp-network-analyst`). `observability.agent` is the Observability AI Assistant id and does not exist in Agent Builder, so the editor errors with `Agent "observability.agent" not found`.

---

## Claude Code Skills

Authoring skills live in `.claude/skills/` of this project:

| Skill | When to use | Files created/modified |
|---|---|---|
| `/add-scenario` | Add a new industry-vertical scenario with 9 services and 20 fault channels, at schema 1.3 | Creates `scenarios/<id>/` folder (scenario.yaml, 20 channel files, 9 service files — pure YAML, no Python) |
| `/add-fault-channel` | Replace one fault channel in an existing scenario | Replaces `scenarios/<id>/channels/NN-<slug>.yaml` and updates `agent_config.system_prompt` in `scenario.yaml` |
| `/upgrade-scenario` | Check or migrate scenario schema versions (1.3 is per-channel work that needs user input) | `scenarios/<id>/` (Mode C: `scenario_engine/schema.yaml`) |
| `/add-telemetry-generator`, `/upgrade-telemetry-generator` | Create or upgrade a generator (generator schema 1.1) | `generators/<id>/` |

The scenario skills enforce the same guardrails: scope is limited to `scenarios/<id>/`, channel 1–15 must be HITL, channels 16–20 must be plausibly auto-remediable, and telemetry follows the Realism checklist (`.claude/skills/add-scenario/BRIEF.md`) with no `chaos.*` or other demo attributes. See `.claude/skills/add-scenario/GUARDRAILS.md` and `.claude/skills/add-fault-channel/GUARDRAILS.md` for the full rule set.

The demo image also installs the **platform-ops** skill (`claude-skills/platform-ops/`) into the code-server Claude Code, for carrying out `opsctl` remediations (see Scenario schema 1.3 → Platform state and the ops API).

---

## Deployer Architecture & URL Derivation

### Mixin Pattern and Step Indexing

The deployer is composed of mixins (`SloMixin`, `AlertingMixin`, `DashboardMixin`, etc.), each contributing one or more numbered steps to `DeployProgress`. Steps are referenced by index via `self._step(n)`. Adding a new step at any index requires bumping all `_step()` calls in every file with a higher index.

**Step index assignments** (source of truth: `StepIdx` in `elastic_config/deployer_base.py`):
| Index | Step | File |
|-------|------|------|
| 0 | Connectivity check | `deployer.py` |
| 1 | Derive Elasticsearch URL | `deployer.py` |
| 2 | Derive OTLP endpoint | `deployer_otlp.py` |
| 3 | Clean up old artifacts | `deployer.py` |
| 4 | Configure platform settings (serverless: also enables nightshift, with onboarding enable run as the project admin so Kibana creates the "Local Elasticsearch" connector the sandbox queries through; see elastic/pk-edu-tools#251) | `deployer_platform.py` |
| 5 | Generate APM rollup data | `deployer_apm.py` |
| 6 | Deploy workflows | `deployer_workflows.py` |
| 7 | Index knowledge base (serverless: also one Nightshift Wiki runbook per channel and a `[launch-next:<ns>]` Nightshift custom context snippet; the step fails when the runbooks are not written) | `deployer_kb.py` |
| 8 | Deploy AI agent tools + skills | `deployer_agent.py` + `deployer_skills.py` |
| 9 | Create AI agent | `deployer_agent.py` |
| 10 | Create scenario stream | `deployer_streams.py` |
| 11 | Knowledge indicators | `deployer_streams.py` |
| 12 | Create significant events (serverless: skipped, the Universal alert rules replace them) | `deployer_streams.py` |
| 13 | Create data views | `deployer_views.py` |
| 14 | Import executive dashboard | `deployer_dashboard.py` |
| 15 | Create alert rules (serverless: Universal rules + 4 action policies + the scenario's Nightshift automation) | `deployer_alerting.py` |
| 16 | ECS log backfill | `deployer_backfill.py` |
| 17 | APM anomaly detection (start, then wait for catch-up) | `deployer_apm.py` |
| 18 | Create logs ML jobs (rate + categorization) | `deployer_aiops.py` |
| 19 | Create SLOs | `deployer_slos.py` |
| 20 | Install OTel integrations | `deployer_integrations.py` |
| 21 | OOTB package templates (alert rules, SLOs, ML jobs) | `deployer_integrations.py` + `deployer_package_templates.py` |

**OTel integrations run last (steps 20–21)** — Fleet readiness can take several minutes on Serverless; running after SLOs lets the rest of the stack deploy without blocking on Fleet/EPM. The step can still fail or skip without aborting prior work.

**Package templates are cluster-shared (step 21)** — `_create_ootb_package_templates` turns every installed package's `alerting_rule_template`, `slo_template` and `ml_module` assets into alert rules, SLOs and anomaly detection jobs. Their ids come from the template (SLO ids are sanitized by `slo_id_for_template`; ML jobs keep the shipped ids), they carry no scenario namespace, every deploy upserts them, and teardown never deletes them. Packages the active scenario does not install are switched off instead: rules and SLOs are disabled, datafeeds stopped. SLOs are found by the `ootb-template` + `ootb-package:<pkg>` tags, ML jobs by `custom_settings.ootb_package`. ML modules are set up through Kibana's `POST /internal/ml/modules/setup/{id}` (`elastic-api-version: 1`), falling back to the ES ML API when Kibana does not know the module. A module whose `defaultIndexPattern` matches none of its package's `discovery.datasets` is pointed at those datasets instead (`ml_index_pattern`; aws_elb_metrics_otel 0.12.x reads `metrics-aws.applicationelb.otel-*` while the package writes `aws.elb.otel`). Generator coverage of these templates is tested in `tests/test_slo_template_emit.py` and `tests/test_ml_module_emit.py` against `tests/fixtures/{slo_templates,ml_modules}.json` (`scripts/snapshot_package_templates.py`); see `.claude/skills/add-telemetry-generator/TEMPLATES.md`.

**Library investigation workflows (steps 6 and 21)** — `deployer_workflow_templates.py` deploys each vendored Template Library workflow (`elastic_config/workflows/library/`, refreshed with `scripts/snapshot_workflow_templates.py`) whose required ES|QL steps all read datasets an enabled generator writes, e.g. the four AWS `*-investigation-otel` workflows when the AWS generators run. They are cluster-shared like the OOTB rules: found by template name, upserted with `enabled: true` (a library template has no `enabled` field and would come up disabled), tagged `ootb-workflow`, never deleted on teardown. Step 21 then gives each OOTB package rule that reads the evidence step's data, groups by its `kibana.alert.grouping.<Dim>` and reads one of its metrics a `.workflows` action (`summaryMode: false`), e.g. only "[AWS RDS OTel] Database connections high" starts the RDS investigation. The scenario's chaos-channel rules and their RCA workflows are untouched, so one fault can run both. Resource-id inputs come from generators' `workflow_input_values`; a scenario adds `workflow_template_inputs` (`elastic_config/workflow_templates.py`).

**Skills deploy as part of step 8** — `_deploy_tools()` calls `_deploy_skills()` after deploying all tools; `step.items_total` is set to `len(tools) + len(skill_defs)`. No step index bump required.

**Gotcha:** When inserting a step, update `_step(n)` calls in every mixin file that uses a higher index. There are typically 9+ files involved.

### Elasticsearch URL Derivation (Three-Strategy Hierarchy)

The function `_derive_elastic_url(kibana_url, api_key, explicit="")` in `app/main.py` implements this priority order:

1. **Explicit** — if the user supplied `ELASTIC_URL` env var or typed one in the UI, use it directly
2. **Fleet API** — `GET {kibana_url}/api/fleet/outputs` (requires auth header `ApiKey {api_key}`). Find the item with `"name": "default"` and use its `hosts[0]`
3. **URL substitution** — replace `.kb.` with `.es.` in the Kibana URL (Elastic Cloud pattern)

```python
def _derive_elastic_url(kibana_url: str, api_key: str, explicit: str = "") -> str:
    if explicit:
        return explicit.strip().rstrip("/")
    try:
        resp = client.get(f"{kibana_url}/api/fleet/outputs",
            headers={"Authorization": f"ApiKey {api_key}", "kbn-xsrf": "true"})
        if resp.status_code == 200:
            for item in resp.json().get("items", []):
                if item.get("name") == "default":
                    hosts = item.get("hosts", [])
                    if hosts:
                        return hosts[0].rstrip("/")
    except Exception as exc:
        logger.warning("Fleet API ES URL derivation failed: %s", exc)
    if ".kb." in kibana_url:
        return kibana_url.replace(".kb.", ".es.")
    return ""
```

**CRITICAL:** Use `logger.warning()` in the except block — `except Exception: pass` silently swallows Fleet API failures and makes derivation failures impossible to diagnose.

### OTLP Endpoint Derivation

`_derive_otlp_endpoint(client)` in `elastic_config/deployer_otlp.py` tries two strategies in order (retrying up to 4 times with 5 s between attempts to handle newly provisioned clusters):

1. **Cluster settings API** — `GET {elastic_url}/_cluster/settings`, extracts `persistent.cluster.metadata.display_name` (falls back to `defaults.cluster.name`), converts `"Name (ID)"` → `"Name-ID"`, combines with the cloud suffix from the ES URL → `https://{alias}.ingest.{suffix}:443`
2. **URL substitution** — replace `.es.` with `.ingest.` in the ES URL, append `:443` if missing

The `OTLP_ENDPOINT` env var is **not** handled inside this function — it is checked by callers before calling `_derive_otlp_endpoint`.

Each candidate is verified with `_verify_otlp_candidate(client, url)`:
```
POST {url}/v1/logs  body: {"resourceLogs": []}
```
Returns the first candidate whose `resp.status_code < 500` (any non-5xx, including 4xx, counts as reachable). If all attempts fail, returns `None`.

**Fallback in auto-deploy** — If the deployer returns an empty `otlp_endpoint` (probes failed),
`app/main.py` uses a pre-computed fallback derived from `ELASTIC_URL` at startup (`.es.` → `.ingest.:443`) without a live probe. Priority chain in auto-deploy:
```
OTLP_ENDPOINT env var  →  deployer result (probe-verified)  →  pre-computed fallback  →  "" (silent drop)
```

**CRITICAL:** `OTLP_ENDPOINT` previously defaulted to `"http://otel-collector:4318"` in `config.py`,
which was always truthy and blocked the deployer-derived endpoint. It now defaults to `""`.

**CRITICAL:** `OTLPClient._send()` silently returns if `self.endpoint` is empty (no exception, no log).
This prevents "Request URL is missing an 'http://' or 'https://' protocol" errors when the endpoint
hasn't been configured yet. Telemetry is dropped until `reconfigure()` is called.

### Auto-Deploy from Environment Variables

If `KIBANA_URL`, `ELASTIC_API_KEY`, **and `ACTIVE_SCENARIO`** are all set in `.env` (or as
container env vars), the app automatically deploys that scenario on startup without requiring
UI interaction.

**`ACTIVE_SCENARIO` must be explicitly set to trigger auto-deploy.** If it is absent (even
though it defaults to `"space"` for runtime purposes), no auto-deploy runs. This is tracked via
`ACTIVE_SCENARIO_SET = bool(os.getenv("ACTIVE_SCENARIO"))` in `app/config.py`.

**Supported env vars:**

| Variable | Required | Notes |
| -------- | -------- | ----- |
| `KIBANA_URL` | Yes | Must be set for auto-deploy and for the selector UI to skip the Connection Settings form |
| `ELASTIC_API_KEY` | Yes | Used for all Elastic API calls |
| `ACTIVE_SCENARIO` | **Yes (for auto-deploy)** | Must be explicitly set; omitting it suppresses auto-deploy even when creds are present |
| `ELASTIC_URL` | No | Auto-derived from `KIBANA_URL` (`.kb.` → `.es.`) if not set |
| `OTLP_ENDPOINT` | No | Auto-derived from ES URL if not set (see OTLP derivation above) |
| `KIBANA_PROXY` | No | Hostname of a reverse proxy in front of Kibana; used for all user-facing links (see below) |
| `OPERATOR_EMAIL` | No | Pre-fills the email field in the Chaos UI (fallback when `X-Forwarded-User` header is absent) |

### Selector UI Behaviour with `.env` Credentials

The selector UI (`/`) adapts based on whether credentials are pre-configured:

- **Credentials present** (`KIBANA_URL` + `ELASTIC_API_KEY` in env): the Connection Settings
  form is hidden. Selecting a scenario shows a "Ready to Launch" panel with only a Launch button.
  The launch request sends only `scenario_id`; the backend fills in credentials from env vars
  (falling back to env vars when the SQLite store has no persisted creds).
- **No credentials**: the Connection Settings form is shown as normal.
- **Already-deployed scenario**: clicking a card that is already running shows neither panel —
  the deployment banner links (Landing, Dashboard, etc.) are sufficient.
- **After successful deploy**: the "Ready to Launch" panel is hidden and the deployments banner
  refreshes to show the running scenario.

**API endpoint:** `GET /api/setup/env-creds` → `{"has_env_creds": bool, "scenario": str}`

### Selector UI — Deployment Action Buttons

Each active deployment in the selector UI (`app/selector/static/index.html`) shows a row of action buttons/links:

| Button | Color | URL / Action |
| ------ | ----- | ------------ |
| Executive Dashboard | teal (`--teal`, black text) | `{d.kibana_display_url}/app/dashboards#/view/{d.namespace}-exec-dashboard` (new tab) |
| Chaos | amber (`--amber`, black text) | `/chaos?deployment_id=...` |
| Stop & Teardown | red (`--red`, white text) | JS `stopAndTeardown()` |

**Executive Dashboard link** uses `d.kibana_display_url` (from `/api/deployments`), which is `KIBANA_PROXY or kibana_url`.

### Kibana Proxy for User-Facing Links (`KIBANA_PROXY`)

When Kibana is served via a reverse proxy (e.g. an Okta-protected gateway, an ngrok tunnel,
or a corporate load balancer), the public URL differs from the real Kibana endpoint.
`KIBANA_PROXY` separates these two concerns:

- **`KIBANA_URL`** — always the real Kibana host; used for all internal API calls (deployer, workflow engine, auth checks, etc.)
- **`KIBANA_PROXY`** — the public-facing URL; used only where a human will click

**Affected surfaces (all fall back to `KIBANA_URL` when `KIBANA_PROXY` is unset):**

| Surface | Mechanism |
| ------- | --------- |
| Landing page links (Dashboard, Observability Overview, Agent Builder) | `KIBANA_URL_PLACEHOLDER` → `_inject_theme()` → `kibana_display` |
| Chaos UI active channel cards (ALERTS, CASES buttons) | `KIBANA_URL_PLACEHOLDER` → `_inject_theme()` → `window.KIBANA_URL` in JS |
| Notification workflow email (significant event alert) | `__KIBANA_URL__` template var in YAML |
| AI agent system prompt (`## Mission Context`) | `self.kibana_display_url` in `_generate_system_prompt()` |
| Claude Code links in code-server chat | `KIBANA_PROXY` documented in generated `/app/CLAUDE.md` via `entrypoint.sh` |

**Implementation:**

- `app/config.py` — `KIBANA_PROXY = os.getenv("KIBANA_PROXY", "").strip().rstrip("/")`
- `app/main.py` — `_inject_theme()` computes `kibana_display = KIBANA_PROXY or kibana` and substitutes `KIBANA_URL_PLACEHOLDER`
- `elastic_config/deployer.py` — `ScenarioDeployer.__init__` accepts `kibana_proxy` param, sets `self.kibana_display_url = kibana_proxy or self.kibana_url`
- `elastic_config/deployer_workflows.py` — adds `yaml_content.replace("__KIBANA_URL__", self.kibana_display_url)` alongside other template substitutions
- Workflow YAML template `significant_event_notification.yaml` — uses `__KIBANA_URL__` in the email body
- `elastic_config/deployer_agent.py` — includes `self.kibana_display_url` in `**Kibana URL**` line of agent system prompt
- `docker/elastic-launch-demo/entrypoint.sh` — the `node -e` block that generates `/app/CLAUDE.md` now includes `KIBANA_PROXY` in the connection-details table and a "Kibana Links You Give the User" section with the explicit rule: display links use `$KIBANA_PROXY`, API calls use `$KIBANA_URL`

**Gotcha:** `KIBANA_PROXY` affects only user-visible links. It is never used for any HTTP request the
app makes to Kibana. Do not set it as a replacement for `KIBANA_URL` — both must be set when using a proxy.

**Protocol normalization:** `KIBANA_PROXY` can be set with or without `https://`. `app/config.py` normalizes it at load time — if the value has no `http://` or `https://` prefix, `https://` is prepended automatically. Without this, a bare hostname like `o11y-launch-next.kb.us-west2.gcp.elastic-cloud.com` produces relative URLs in the browser (navigating to localhost instead of Kibana).

**Selector UI (`/api/deployments`):** The `/api/deployments` endpoint now includes a `kibana_display_url` field (= `KIBANA_PROXY or kibana_url`) alongside `kibana_url`. JavaScript in `app/selector/static/index.html` uses `d.kibana_display_url` for the Executive Dashboard link so it respects the proxy.

**Progress visibility:**

- Each deployer step is logged at INFO level: `[auto-deploy:{scenario}] {step} — {status}`
- The selector UI (`/`) detects an in-progress auto-deploy via `GET /api/setup/active-deploys`
  and automatically shows the progress panel without requiring the user to click Launch

**start.sh:** Uses `command -v python3` to resolve the active venv's Python rather than
`/usr/bin/python3`. Do not use `sudo` — it resets PATH and loses the venv. If root is needed
for port binding, use `sudo env PATH="$PATH" "$PYTHON" -m uvicorn ...` instead.

### User Email Detection (`/api/user/info`)

Priority order for auto-populating the operator email in the Chaos UI:

1. `X-Forwarded-User` request header (set by reverse proxies — Okta SSO, OAuth2 Proxy, etc.)
2. `OPERATOR_EMAIL` environment variable (useful in Instruqt, k8s, or any environment without SSO)

```python
email = request.headers.get("X-Forwarded-User", "") or os.environ.get("OPERATOR_EMAIL", "")
```

### Chaos UI — Active Channel Card Structure

Each active fault channel is rendered as a card in the Active Channels panel (`app/chaos_ui/static/app.js` → `updateActiveChannels()`). The card layout is:

```
ac-header       (channel number + elapsed time)
ac-name         (fault name)
ac-subsystem    (subsystem | affected services)
ac-expiry       (auto-expires countdown)
ac-owner-tag    (shown only when channel is owned by another session)
ac-action-row   (flex row containing all action buttons)
  └─ ac-resolve-btn   RESOLVE (enabled only for the owning session)
  └─ ac-kibana-btn    ALERTS  (links to Observability Alerts page)
  └─ ac-kibana-btn    CASES   (links to Observability Cases page)
```

**Kibana link URLs** (template URLs baked into `app.js`, prefixed with `window.KIBANA_URL`):

- Alerts: `/app/observability/alerts?_a=(controlConfigs:!(...),rangeFrom:now-2m,rangeTo:now)` — pre-filtered to active alerts, 2-minute window
- Cases: `/app/observability/cases?cases=(from:now-30d,page:1,perPage:10,sortField:createdAt,sortOrder:desc,to:now)`

`window.KIBANA_URL` is injected by `_inject_theme()` via `KIBANA_URL_PLACEHOLDER` in `app/chaos_ui/static/index.html`, so it automatically respects `KIBANA_PROXY`. The ALERTS and CASES buttons always render regardless of whether `KIBANA_URL` is populated.

### Chaos UI — Channel Auto-Expiry & Timeout

Active fault channels auto-resolve after `MAX_FAULT_DURATION` seconds. The timeout is configurable via the `CHANNEL_TIMEOUT` environment variable (default: `3600` = 1 hour).

**Backend (`app/chaos/controller.py`):**

- `MAX_FAULT_DURATION = CHANNEL_TIMEOUT` (read from `app/config.py` at import time)
- `_expire_stale()` is called lazily (no background thread) — expiry is checked on every call to `is_active()`, `get_status()`, or `validate_session()`
- Expired channels are persisted to SQLite via `store.expire_channels()`

**Frontend (`app/chaos_ui/static/app.js` → `updateActiveChannels()`):**

- `MAX_DURATION = window.CHANNEL_TIMEOUT || 3600` — drives the "Auto-expires in Xh Xm Xs" countdown and the elapsed time display ("Xh Xm Xs ago")
- Elapsed and remaining times always display hours, minutes, and seconds (e.g. `0h 5m 30s`)

**Injection pipeline:**

- `app/config.py` — `CHANNEL_TIMEOUT = int(os.getenv("CHANNEL_TIMEOUT", "3600"))`
- `app/main.py` — `_inject_theme()` adds `"CHANNEL_TIMEOUT_PLACEHOLDER": str(CHANNEL_TIMEOUT)` to its replacements dict
- `app/chaos_ui/static/index.html` — `window.CHANNEL_TIMEOUT = CHANNEL_TIMEOUT_PLACEHOLDER;` (replaced at serve time)

**Setting the timeout:** Add `CHANNEL_TIMEOUT=<seconds>` to `.env`. A restart is required for the new value to take effect.

---

## Tool Naming Convention

All Agent Builder tool IDs are **namespace-prefixed** using `scenario.prefixed_tool_id(base_id)` (defined in `scenario_engine/base.py`). This allows multiple scenarios to coexist in the same Agent Builder instance without ID collisions.

```python
def prefixed_tool_id(self, base_id: str) -> str:
    p = f"{self.namespace}_"
    if base_id.startswith(p):
        return base_id
    return f"{p}{base_id}"
```

**Examples (space scenario, namespace `nova7`):**

| Base name | Prefixed ID |
| --------- | ----------- |
| `search_error_logs` | `nova7_search_error_logs` |
| `remediation_action` | `nova7_remediation_action` |
| `escalation_action` | `nova7_escalation_action` |
| `launch_safety_assessment` | `nova7_launch_safety_assessment` |

**CRITICAL: This convention must be applied consistently everywhere a tool name appears:**

1. **Tool creation** (`deployer_agent.py` `_deploy_tools`) — workflow tools (`remediation_action`, `escalation_action`) must use `self.scenario.prefixed_tool_id(...)`, not bare string literals
2. **Tool cleanup** (`_cleanup_agent`) — same, use `prefixed_tool_id()` not hardcoded strings
3. **Scenario teardown** (`_teardown_scenario` → `_cleanup_agent`) — uses `prefixed_tool_id()` for each tool name; do NOT use a flat hardcoded set
4. **Agent system prompt** — Tool Selection Guide and Remediation instructions must reference prefixed IDs so the LLM calls the correct tool name
5. **Knowledge base documents** — Investigation Procedure and Remediation sections reference tool names; use `self.scenario.prefixed_tool_id(...)` inside the f-string
   - On serverless, `_generate_wiki_runbook` writes the same facts to Nightshift Wiki (`runbook` pages, slug `{ns}-chNN-<error_type>`, title `"Runbook: {scenario_name}: {name}"`). It must not name Agent Builder tools or skills, and it carries no channel wording: the runbook opens with `{name} ({subsystem})`, states the `fault_scope` as a fact ("Other clusters, pools and zones are unaffected"), gives the `remediation_command` as a code block (else the `remediation_action` name), renders `remediation_effects.verification` as "Recovery is confirmed when:" bullets, and points evidence at the ERROR log lines' attributes first (spans corroborate). The Nightshift custom context snippet is neutral too ("Environment: {scenario_name}", root-cause evidence in `attributes.*` on ERROR lines, Wiki runbooks with the remediation command and recovery signals). When you add a field to `_generate_kb_doc`, add it there too

**The `platform.core.cases` tool is a built-in — it is NOT prefixed and should never be passed through `prefixed_tool_id()`.**

---

## Teardown Safety Rules

Teardown must delete **only** resources created for the scenario. The scenario's `namespace` (e.g. `nova7`) is the primary scoping mechanism.

### Safe to delete (scenario-specific by design)

| Resource | Mechanism | Risk |
| -------- | --------- | ---- |
| Elasticsearch indices | Exact names: `{ns}-knowledge-base`, `{ns}-significant-events-audit`, etc. | Very low |
| AI agent | Exact ID: `{ns}-analyst` | Very low |
| Tools | Exact prefixed IDs from `scenario.tool_definitions` + `prefixed_tool_id("remediation_action")` + `prefixed_tool_id("escalation_action")` | Very low |
| Executive dashboard | Exact ID: `{ns}-exec-dashboard` | Very low |
| Service stream | Exact name: `logs.otel.{ns}` (deletion also removes all significant events) | Very low |
| APM ML jobs | Pattern: `apm-{ns}-*` | Very low |
| SQLite records | Exact `deployment_id` | Very low |

### Tag/name-based deletion (moderate risk)

| Resource | Mechanism | Risk |
| -------- | --------- | ---- |
| Alert rules | Name contains `scenario_name` — deletes ALL rules whose name includes the scenario name. Serverless also deletes the Universal rules by fixed id (`{ns}-chNN`) and `is_scenario_alert_rule` matches on `kind: alert` rules (`"{scenario_name}: "` prefix + `ns` tag, or the legacy `"{scenario_name} CH"` prefix), plus the 4 action policies (`{ns}-rca-hitl`, `{ns}-rca-auto`, `{ns}-case-close`, `{ns}-nightshift`) and the scenario's Nightshift automation (exact name `"{scenario_name} Investigation"`, so other scenarios' automations are never matched) | Moderate — user-created rules named to match will be deleted |
| Cases | Tag parameter: `{"tags": ns}` — deletes ALL cases with that tag | Moderate — same risk |
| Workflows | Name contains `scenario_name` OR name starts with `{ns}-` | Moderate — workflows manually named to match will be deleted |

### Deleted despite not being scenario-scoped

- **APM rollup data streams** (`metrics-transaction.1m.otel-*`, `metrics-service_destination.1m.otel-*`, `metrics-service_summary.1m.otel-*`) — `_cleanup_apm_rollup` removes them on teardown so the next deploy's ML job trains on a clean baseline instead of history that includes prior live fault periods

### Do NOT delete

- **Generic data views** (`logs-*`, `metrics-hostmetricsreceiver.otel-*`) — no scenario name in their name; used by OTel dashboards generally

### Scenario-named data views

Three data views are created with `{scenario_name}` in their display name and should be deleted on teardown. Delete by their fixed IDs (URL-encode `*` as `%2A`):

| ID | Display name | Delete? |
| -- | ------------ | ------- |
| `logs.otel.{ns}` | `{scenario_name} Logs` | Yes — namespace-specific, safe to delete |
| `traces-*` | `{scenario_name} Traces` | Yes |
| `metrics-*` | `{scenario_name} Metrics` | Yes |
| `logs-*` | `logs-*` | No — generic OTel view |
| `metrics-hostmetricsreceiver.otel-*` | `metrics-hostmetricsreceiver.otel-*` | No — generic OTel view |

**Kibana data view delete API:**
```
DELETE /api/data_views/data_view/{id}
```
IDs containing `*` must be URL-encoded: `traces-*` → `traces-%2A`, `metrics-*` → `metrics-%2A`.
Use `urllib.parse.quote(view_id, safe="")` in Python. The Logs data view ID (`logs.otel.{ns}`) contains no `*` and does not need encoding.

### Teardown step index assignments (`teardown_with_progress`)

| Index | Step |
| ----- | ---- |
| 0 | Stop generators |
| 1 | Delete workflows |
| 2 | Delete alert rules |
| 3 | Delete APM ML jobs |
| 4 | Delete AI agent, tools, skills, and conversations |
| 5 | Delete knowledge base |
| 6 | Delete audit indices |
| 7 | Delete dashboard |
| 8 | Delete service stream |
| 9 | Delete SLOs |
| 10 | Delete cases |
| 11 | Delete data views |

**CSS classes** (`app/chaos_ui/static/style.css`):

- `.ac-action-row` — flex row, `gap: 6px`, `flex-wrap: wrap`, `margin-top: 10px`
- `.ac-kibana-btn` — transparent background, muted border (`--text-secondary`), monospace font, hover brightens to `--text-primary`

### Chaos UI Static Asset Cache-Busting

The chaos page HTML is served dynamically (read from disk at request time in `GET /chaos`), but its JS and CSS are served as static files by FastAPI's `StaticFiles` mount. Browsers aggressively cache static files.

When updating `app/chaos_ui/static/app.js` or `style.css`, increment the `?v=N` query parameter on the corresponding `<script src>` and `<link rel="stylesheet" href>` tags in `app/chaos_ui/static/index.html`. Because `index.html` is read fresh on every request, the new version query string is served immediately without a server restart, forcing browsers to fetch the updated assets.

```html
<link rel="stylesheet" href="/chaos/static/style.css?v=2">
<script src="/chaos/static/app.js?v=2"></script>
```

### Kibana Authentication Verification

**CRITICAL:** Do NOT use `GET /api/status` to test Kibana connectivity with an API key — it is unauthenticated and will return 200 even with a wrong or missing API key.

Use an auth-required endpoint instead:
```
GET {kibana_url}/api/spaces/space
headers: {"Authorization": "ApiKey {api_key}", "kbn-xsrf": "true"}
```
Returns 200 with valid credentials, 401/403 with bad API key.

### Test Connection Endpoint Pattern

`POST /api/setup/test-connection` tests each component independently and returns per-component results:

```json
{
  "kibana_ok": true,
  "kibana_error": null,
  "es_ok": true,
  "es_error": null,
  "elastic_url": "https://...",
  "otlp_ok": false,
  "otlp_error": "HTTP 401",
  "otlp_endpoint": "https://..."
}
```

The UI uses `kibana_ok`, `es_ok`, `otlp_ok` to set ✅/❌ indicators per field. A combined status string reads `Kibana: OK | Elasticsearch: OK | OTLP: Not verified`. Message color is red if ANY component failed (`anyFail = kibana_ok === false || es_ok === false || otlp_ok === false`).

### UI Checkmark Clearing Rules

The `clearConnChecks()` JS function must be wired to `oninput` on ALL four credential fields:
- Kibana URL (`oninput="deriveUrls(); clearConnChecks()"`)
- API Key (`oninput="clearConnChecks()"`)
- Elasticsearch URL (`oninput="clearConnChecks()"`)
- OTLP Endpoint (`oninput="clearConnChecks()"`)

Missing `oninput` on the advanced fields (ES URL, OTLP) causes stale ✅/❌ to persist after the user edits those fields.

### Field Repopulation on Test

When the test returns a derived `elastic_url` or `otlp_endpoint`, repopulate empty fields OR fields the user hasn't manually edited:
```javascript
const esField = document.getElementById('es-url');
if (data.elastic_url && (!esField.value || !esField.dataset.manual))
    esField.value = data.elastic_url;
```
Use `dataset.manual = "1"` (set on manual edits) to distinguish user-typed values from auto-derived ones. Without the `!esField.value` guard, an empty field never repopulates if it previously had `dataset.manual` set.
