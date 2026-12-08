# Adapters

## Contract (`ingestflux/source.py`)

```python
class Adapter(Protocol):
    name: str
    columns: tuple[str, ...]          # output schema, in order
    snapshot_tokens: bool             # contractual snapshot guarantee (never inferred)
    def pages(self, http: Http) -> AsyncIterator[Page]: ...
    async def fetch(self, http: Http, ref: RecordRef) -> Record: ...
```

- `pages()` yields `Page(refs, number?, snapshot?, total?)`. Fill in only the optional fields the
  source actually provides. The engine validates whatever is present.
- `fetch()` returns `Record(id, revision, row)`. The `row` keys must equal `columns`, and the
  values must be scalars (`str | int | float | bool | None`). Flattening lists is the adapter's
  job. The engine rejects a record whose `id` or `revision` differs from the listing reference.
- Use `http.get_shared_json(url, kind)` for resources that many records link to (owners, labels,
  projects). It deduplicates concurrent lookups and caches results for the run (ADR 0008). It
  must only be used for responses that do not depend on which record asked.
- Use `http.get_json(url, kind)` for every other request. URLs taken from responses go through the same
  call, so the same-origin policy applies to them automatically. `kind` labels telemetry
  (`list`, `detail`, `resource`, ...).
- Read untrusted JSON with `field_of(obj, key, type, where)`. It raises `MalformedResponse`
  instead of `KeyError` or `TypeError`.

**Optional capabilities**, detected with `getattr`, so a minimal adapter still works:

| Capability | Enables | If absent |
|---|---|---|
| `version: str` | cache invalidation when the mapping changes (bump it) | `"0"` |
| `Record.dependencies` (URL to revision) | reuse that accounts for linked resources | the row has no dependencies |
| `async revalidate(http, url) -> str` | reuse of rows that have dependencies | such rows are never reused |
| `random_page_access = True` and `async fetch_page(http, n, snapshot) -> Page` with `total_pages` | parallel pagination (requires `snapshot_tokens`) | sequential pages |
| `wires` (tuple) and `grpc_service` | the `source.wire` toggle beyond JSON. With `grpc`, the engine attaches `http.grpc` (a `GrpcClient` with `unary()` and `get_shared()`) and the adapter must use it | `json`, `json-gzip` only |

Planned contract additions, each added in the phase that first needs it: declared rate limits and
a concurrency ceiling (Phase 2/5), linked-resource cache keys and freshness (Phase 3/4), and
random-page-access capability (Phase 4).

### Writing a new adapter
Copy `adapters/synthetic.py`, change the URLs, field mapping and `columns`, then register the name
in `cli.make_adapter`. Add tests that run against a local fake server, using the `running_app`
helper in `tests/conftest.py`.

## `synthetic`: the bundled simulator

| Endpoint | Notes |
|---|---|
| `GET /api/v1/records?page&page_size[&snapshot]` | Page-numbered listing. `snapshot` pins the listing and returns 410 after the snapshot changes. `links.next` is absolute and carries the snapshot |
| `GET /api/v1/records/{id}` | Detail. `owner.href` links a shared resource |
| `GET /api/v1/resources/{id}` | Shared linked resource. With the default skewed distribution, a few resources are referenced by most records |
| `GET /api/v1/metadata` | Dataset identity and capabilities |
| `GET /_sim/stats`, `POST /_sim/reset` | Ground-truth request counters (these calls are not counted) |

Output columns: `id, revision, updated_at, title, status, priority, tags (joined with "|"),
owner_id, owner_name, description`. The independent reference implementation of this mapping is in
`ingestflux_sim/reference.py`.

Fault switches (`ingestflux_sim.server.Faults`): latency, a bounded server concurrency limit,
per-record failure status, malformed bodies, snapshot change after N pages, and offset drift.
Throttling (429 + Retry-After), timeouts, insertions, deletions and revision changes are added in
the phases that test them.

## Feasibility of the external adapters (Phase 5)

Research notes with source URLs are in [research/2026-12-04-public-docs.md](research/2026-12-04-public-docs.md).

### GitHub REST: proposed first workflow
**Export the issues of one public repository** (`GET /repos/{owner}/{repo}/issues?state=all&per_page=100`).
- Pagination is page-numbered and must follow the `Link` header (the documentation says not to
  build URLs). There is no snapshot token and no declared total, so the result is always
  `best_effort`.
- Pull requests are included in the response. The adapter will expose an `is_pull_request` column
  rather than filter them silently.
- The linked resources are labels, milestones and users. They are embedded in issue responses, so
  **no detail or linked-resource requests are needed**. We will not add them just to show off
  caching. The interesting GitHub-specific features are conditional requests (an authorized 304
  does not count against the primary limit) and rate-limit header handling.
- Limits: 60 requests/hour unauthenticated and 5,000 authenticated. The provider says to make
  requests serially, so the adapter's concurrency ceiling will be **1**. The default request
  budget will be small (for example 20), and the run fails when the budget runs out.
- Send `X-GitHub-Api-Version` explicitly. Without it, requests default to `2022-11-28`, which is
  supported until 2028-03-10. The latest version is `2026-03-10`.
- Personal data: issue author logins are public but personal. The default columns will be
  limited, and this will be documented.

### IBM ETM (RQM): what can be built from public documentation
- The Reportable REST API
  (`/qm/service/com.ibm.rqm.integration.service.IIntegrationService/resources/<projectAlias>/<type>`)
  returns **Atom feeds** of XML. Paging uses `<link rel="next">`, and IBM's docs say page size is
  set on the server. The authoritative wiki page (RqmApi) **requires a jazz.net login and was not
  read**, so the paging and authentication details rest on IBM support pages and community forum
  answers.
- OSLC QM 2.0/2.1 is a separate, standardized API (RDF). It has opt-in, by-default-unstable
  paging (`oslc.paging`, `oslc:nextPage`). It will not be mixed with the Reportable API.
- There is no public endpoint that authorizes automated testing. The jazz.net sandbox terms limit
  it to evaluation with test data and say nothing about API automation. Verification will
  therefore stop at **level 3** (synthetic Atom fixtures + a local RQM-like simulator) unless you
  provide an authorized environment.
- Expected status statement: *"RQM adapter implemented from public documentation and verified
  against synthetic Atom/XML fixtures; live IBM ETM compatibility remains unverified."*
