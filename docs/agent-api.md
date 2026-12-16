# REST API Reference

Trove exposes a clean HTTP JSON API alongside MCP — both share the same graph store, auth layer, metadata filters, and validation rules. Use the HTTP API for web apps, custom automations, Obsidian/Raycast plugins, or non-MCP agents.

- **New to Trove's concepts?** Read [How Agents Use Trove](agent-usage.md) first.
- **Using an MCP client (Claude, Cursor, Codex)?** See [MCP Access](mcp.md).
- **Looking for scoring, packing math, HNSW indexing, or reconciliation internals?** See [Architecture & Internals](architecture.md).

---

## 1. Auth, Scopes & Runtime Config

### Health & Runtime Configuration

| Method & Path | Auth | Description |
|---|---|---|
| `GET /health` | Public | Liveness check (`{ ok: true }`) |
| `GET /ready` | Public | Store readiness check (`{ ok, service, store }`) |
| `GET /v1/config` | Public | Uncached (`Cache-Control: no-store`) runtime frontend config so a single Docker image configures itself from env vars without rebuilding: `{ clerkPublishableKey, billingEnabled, posthogToken, allowOrgCreation, selfHosted }` |
| `GET /v1/openapi.json` | Public | OpenAPI 3.1 spec for the source and read routes, with every error code. `info.version` is the contract version; a breaking change bumps its major |
| `GET /v1/tools` | `graph:read` | Machine-readable tool catalog (shared with MCP) |
| `GET /v1/me` | Authenticated | Current caller identity, active tenant/space, scopes, and impersonation status |
| `PUT /v1/me/communications` | Authenticated | Update digest / email communication preferences |
| `GET /v1/keys` · `POST /v1/keys` · `DELETE /v1/keys/:id` | Authenticated | List, create, and revoke per-user `trove_` API keys |

### Authentication Modes

Send credentials via `Authorization: Bearer <token>`. Trove resolves bearer tokens in five ways:

1. **Service tokens** (`TROVE_SERVICE_TOKENS` env var) — format `token|actor_id|scope,scope` (semicolon-separated). Ideal for self-hosting, CI, backend pipelines, and headless admin management (`graph:admin`).
2. **Space-pinned API keys (`trove_…`)** — minted via `POST /v1/admin/orgs/:org/graphs/:graph/keys` for one isolated graph. Works in **both** `token` and `clerk` modes with **no Clerk required**; permanently locked to that graph.
3. **Per-user API keys (`trove_…`)** — minted in the dashboard (`/v1/keys`) in Clerk deployments.
4. **Clerk OAuth access tokens (`oat_…` or JWT)** — used by claude.ai / Claude Desktop connectors (see [oauth.md](oauth.md)).
5. **Clerk session JWTs** — used by the web dashboard.

*(Local dev runs with auth disabled when neither `TROVE_SERVICE_TOKENS` nor Clerk is configured, or when `TROVE_ALLOW_UNAUTHENTICATED=1` is set on localhost.)*

### Scopes

| Scope | Grants access to |
|---|---|
| `graph:read` | `recall`, `search`, `grep`, `read`, `neighborhood`, `graph-chat`, `project`, briefs, index, stats |
| `graph:write` | All write scopes below (`capture`, `update`, `link`, `ingest`) and direct `POST /v1/sources/upload` |
| `graph:write:capture` | Creating new notes (`remember` create path, `capture`) |
| `graph:write:update` | Revising notes (`remember` update path, `update`), annotations, views |
| `graph:write:link` | `link`, `invalidate-edge`, `forget` |
| `graph:write:ingest` | `ingest`, source uploads (`/v1/sources/upload`, `/v1/sources/upload-url`, `/v1/sources/finalize`) |
| `graph:export` | `GET /v1/export/obsidian` |
| `graph:admin` | Full access: `/v1/admin/orgs/*`, `X-Trove-Space` graph targeting, `events`, `lint`, `jobs`, `cleanup`, admin user/billing routes, and impersonation |

### Optional Request Headers

| Header | Purpose |
|---|---|
| `X-Trove-Space` | Target an isolated org graph: `<org>/<graph>`, `<graph>` (when paired with `X-Trove-Org`), or `<spaceUuid>`. Requires `graph:admin` (or a matching pinned `trove_*` key). Fail-closed: `404 space_not_found`, `403 space_forbidden`, `403 space_suspended`. Cannot be combined with `X-Trove-Impersonate` (`400 invalid_header_combination`). |
| `X-Trove-Org` | Optional companion org slug header when `X-Trove-Space` passes only `<graph>`. |
| `X-Trove-Interface` | Overrides audit attribution on `graph_event.interface_id` (defaults to `http`, `mcp`, or `cli`) |
| `X-Request-Id` | Preserved on `graph_event.request_id` for end-to-end request tracing |
| `X-Trove-Impersonate` | **Admin-only (`/v1` only, never `/mcp`):** Pass a `<clerkUserId>` to read/write that user's graph while keeping your own `actor_id` in the audit log. Does not expose or manage the target's API keys or `/v1/admin/*`. Rejects non-admins (`403 insufficient_scope`), unknown targets (`403 unknown_user`), waitlisted/suspended targets (`403 inactive_user`), and combining with `X-Trove-Space`/`X-Trove-Org` (`400 invalid_header_combination`). |

---

## 2. Storing Knowledge

### Ingesting Raw Sources

#### `POST /v1/ingest` (`graph:write:ingest`)

Stores raw text (meeting transcript, doc, email, log paste) as an immutable Layer 1 **source** split into addressable `text_unit` spans. Body limit: 10 MB.

- **Key fields:** `kind`, `title`, `contentText`, optional `uri`, `metadata` (JSON object), `space` (`"mine"` | `"team"`), `idempotencyKey`.
- **Returns:** `{ source, textUnits }`. Raw sources are evidence — follow up with `POST /v1/remember` to save distilled, recallable notes citing those spans.
- **Identical text merges:** two ingests with the same `kind` and text from one owner are one source, and the later call's title and metadata win. To keep sources apart, or to replace and delete them later, use your own id (below).

#### `PUT /v1/sources/{externalId}` and `DELETE /v1/sources/{externalId}` — Sources Under Your Own Id (`graph:write:ingest`)

For a system that mirrors its own files into Trove. `externalId` is your id for the source, unique per graph: 1–200 letters, digits, `.`, `_`, `:`, `@` or `-` (for example `asset:2902f942`).

- **`PUT`** takes the `POST /v1/ingest` body. It creates the source (`201`), or replaces the one under that id (`200`): its old text, units and chunks are removed in the same transaction. Sending the same text again only updates `title`, `uri` and `metadata`. It never merges with another source that has the same text.
- **Returns:** `{ source, textUnits, externalId, outcome }`, where `outcome` is `"created"`, `"replaced"` or `"unchanged"`.
- **`PUT /v1/sources/{externalId}/file`** takes the `POST /v1/sources/upload` form and does the same with the extracted text.
- **`DELETE`** removes the source and everything under it, and returns `200 { deleted: true }`. Deleting an id that holds nothing returns `{ deleted: false }`, not an error. Pass `?space=team` for a source written to the team space.
- **`Idempotency-Key` header** (up to 128 characters) on these routes and on `POST /v1/sources/upload`. A repeat with the same request returns the first answer, with `Idempotent-Replayed: true`. The same key with a different request is `409 idempotency_conflict`. Only successful answers are kept.

```bash
curl -fsS -X PUT "https://trove.acme.com/v1/sources/asset:2902f942" \
  -H "Authorization: Bearer <graph:admin token>" \
  -H "X-Trove-Space: mission-control/<tenant id>" \
  -H "Idempotency-Key: asset:2902f942:job-41" \
  -H "Content-Type: application/json" \
  -d '{"kind":"file","title":"Price list.xlsx","contentText":"…","metadata":{"campaigns":["c-9"]}}'
```

#### `POST /v1/sources/upload` — Direct Document & Media Upload (No R2 Required) (`graph:write`)

Upload documents directly via `multipart/form-data` with **no external object storage (R2/S3) required**. Trove extracts structured Markdown text automatically and ingests it straight into the caller's graph (or the graph selected via `X-Trove-Space`).

- **Supported document formats (auto-extracted):**
  - **`.pdf`** (`application/pdf`) — page-by-page extraction (`## Page N`)
  - **`.docx`** — headings, paragraphs, lists, and Markdown tables
  - **`.pptx`** — slides in order (`## Slide N`) plus speaker notes
  - **`.ppt`** — legacy binary PowerPoint decks
  - **`.xlsx`** — sheets in workbook order (`## Sheet: <Name>`) rendered as Markdown tables
  - **`.txt`**, **`.md`** — UTF-8 plain text and Markdown
  - Plus images (`image/png`, `image/jpeg`, `image/webp`, `image/gif`) and audio (`audio/*`).
- **Form fields:**
  - `file` *(required)* — binary file, non-empty, **15 MB max**. Generic MIME types (such as `application/octet-stream` or `application/zip`) are normalized automatically from the filename extension.
  - `title` *(optional)* — source title (defaults to the filename).
  - `uri` *(optional)* — canonical link or reference URL.
  - `caption` *(optional)* — short description or caption (useful for images/audio).
  - `metadata` *(optional)* — JSON object string merged onto `source.metadata`.
  - `space` *(optional)* — `"mine"` or `"team"` (only when in a Clerk team workspace).
- **Automatic provenance metadata:** Records `source.metadata.filename`, `source.metadata.mediaExtraction`, and `source.metadata.documentExtraction` (`format`, `mimeType`, `method`, plus `pageCount` / `slideCount` / `sheetCount` when applicable) — returned inline in `recall`, `read`, and `search` `sources` maps.
- **Returns:** `201 { source, textUnits, extraction, document }`. Unsupported formats return `400 unsupported_media_type`; corrupt or oversized archives return `422` (`corrupt_file`, `zip_limit_exceeded`, or `extraction_failed`).

```bash
curl -fsS -X POST "https://trove.acme.com/v1/sources/upload" \
  -H "Authorization: Bearer <token-or-pinned-key>" \
  -F "file=@./q3-roadmap.pptx" \
  -F "title=Q3 Product Roadmap" \
  -F 'metadata={"project":"roadmap","quarter":"Q3"}'
```

#### Optional 2-Step Binary Uploads (R2 / S3) (`graph:write:ingest`)

When Cloudflare R2 / S3 object storage is configured (useful if you also want raw file downloads via `GET /v1/sources/:id/asset`), you can upload all supported documents (`.pdf`, `.docx`, `.pptx`, `.ppt`, `.xlsx`, `.txt`, `.md`), images, audio, and text/JSON/CSV files in two steps:

1. **`POST /v1/sources/upload-url`** — Send `{ title, filename, mimeType, byteSize, space? }`. Normalizes generic MIME types from `filename` and returns a short-lived SigV4 `uploadUrl`, `objectKey`, `storageUri`, and `requiredHeaders` (`Content-Type`, `Content-Length`).
2. **`PUT <uploadUrl>`** — Upload the raw bytes directly to object storage with the required headers.
3. **`POST /v1/sources/finalize`** — Send `{ objectKey, title, mimeType, filename?, uri?, caption?, contentText?, metadata?, space? }`. When `contentText` is omitted on a supported document format, Trove fetches the uploaded object from R2, runs automatic structured text extraction, scans team writes for secrets, and creates the source + text units.
   - **Automatic `metadata.filename` & `metadata.documentExtraction`:** Trove automatically records `metadata.filename` from the explicit `filename` field (or falls back to the trailing segment of `objectKey`) without overwriting a caller-supplied `metadata.filename`, plus `metadata.documentExtraction` when document extraction ran.
4. **`GET /v1/sources/:id/asset`** (`graph:read`) — Serves or redirects to the stored binary asset for a source.

*(Low-level source inspection: `POST /v1/source` reads a source by id; `POST /v1/document` reads a full document view.)*

### Remembering, Updating & Linking Nodes

#### `POST /v1/remember` (`graph:write:capture` / `graph:write:update`)

The single recommended write endpoint for distilled beliefs. Exact title/slug match creates a new revision; otherwise creates a new node.

- **Key fields:**
  - `title`, `type` (`decision`, `claim`, `pattern`, `project`, `task`, etc.), `summary`, optional `content`
  - `nodeId` / `slug` — force updating a specific node
  - `kind` — optional workspace-registered subtype (stored in `metadata.kind` and routed to its default hub)
  - `metadata` — arbitrary caller JSON object merged onto `node.metadata` (see [Metadata Filtering & Inline Source Provenance](#4-metadata-filtering--inline-source-provenance))
  - `evidence` — prefer `{ "quote": "exact words from the span" }` (resolved to a `text_unit` with a W3C `TextQuoteSelector`); `{ "textUnitId": "..." }` also works for IDs served in the session
  - `links` — array of edges to create alongside the node
  - `inferred` — set `true` when saving synthesis with no raw source
  - `space` — `"mine"` or `"team"` (required when in a team workspace)
  - `idempotencyKey` — safe retry key
- **Returns:** `{ action: "created" | "updated", complete, node, similar, ... }`.
  - Check `similar` for near-matches by title/meaning and re-call with `slug` if you meant to update an existing note.
  - `complete: false` flags partial attachments or guardrails (`evidenceRejected`, `evidenceUnserved`, `evidenceUnsupported`, `evidenceStale`, `linkRejected`, `orphanWarning`, `duplicateWarning`, `oversizedAtom`, `uncitedClaim`).

#### Low-Level Write Endpoints

| Endpoint | Scope | What it does |
|---|---|---|
| `POST /v1/capture` | `graph:write:capture` | Create a new node directly; accepts caller `metadata` (with reserved-key protection) |
| `POST /v1/update` | `graph:write:update` | Revise an existing node by ID with optimistic revision check; accepts caller `metadata` (merged with reserved-key protection) |
| `POST /v1/link` | `graph:write:link` | Add a typed bitemporal edge (`fromNodeId`, `toNodeId`, `predicate`, optional `validFrom`/`validUntil`, optional `supersedesEdgeId` to atomically expire the replaced edge). Overlapping world-time versions of `(from, to, predicate)` return `409 { error, conflictingEdgeId }`. |
| `POST /v1/invalidate-edge` | `graph:write:link` | Expire an edge (`invalidationReason: "invalidated"`) without deleting history |
| `POST /v1/forget` | `graph:write:link` | Retire beliefs on the record (`nodeIds`/`slugs` tombstone nodes; `edgeIds` expire links; `query` previews by default with `dryRun: true`; `restore: true` un-tombstones nodes) |
| `POST /v1/annotate` | `graph:write:update` | Attach provenance tags (`supports`, `contradicts`, `mentions`, `todo`, `important_quote`) to a `text_unit` |

---

## 3. Searching & Recalling Knowledge

### `POST /v1/recall` (`graph:read`)

Best for **open-ended questions** (e.g. `"How do we handle annual plan refunds?"`). Runs hybrid search + graph expansion + ranking and packs a token-budgeted brief.

- **Input:** `{ query, tokenBudget?, types?, depth?, includeEvidence?, bodies?, maxSemanticDistance?, metadata? }`
  - `tokenBudget`: default `8000` (covers the entire serialized JSON response).
  - `bodies`: default `false` (bodies appear once in `context`; set `true` to also inline bodies inside `atoms`).
  - `maxSemanticDistance`: cosine-distance ceiling `0–2` (default `0.55`).
  - `metadata`: JSONB `@>` containment filter (details below).
  - **No `asOf`:** `recall` always reflects present belief and rejects `asOf` (use `POST /v1/read` or `POST /v1/neighborhood` for history). Temporal phrases inside `query` (e.g. `"in January"`, `"currently"`) are automatically parsed to reweight ranking and returned in `temporalScope`.
- **Output:** `{ context, atoms, edges, evidence, citations, sources, spentTokens, contextTokens, truncated, weakMatch, temporalScope?, receiptId?, replayUrl? }`
  - `weakMatch: true` indicates no strong direct or semantic match — treat results as leads.
  - `atoms` carry `score`, `hops`, `tokens`, `provenance`, `graph` (`"private"` | `"workspace"`), and `contentTruncated`.

### `POST /v1/search` (`graph:read`)

Low-level hybrid, lexical, or semantic search returning raw matched nodes and `textUnits`.

- **Input:** `{ query, mode?: "hybrid" | "lexical" | "semantic", limit?, includeTextUnits?, types?, metadata? }`
- **Output:** Matched nodes, `textUnits`, and a hydrated `sources` map covering every returned `textUnit`.

### `POST /v1/grep` (`graph:read`)

Best for **exact strings, ticket IDs, error codes, ports, or flags** (regex with automatic literal fallback).

- **Input:** `{ pattern, scope?: "nodes" | "sources" | "all", caseSensitive?, limit?, metadata? }`
- **Output:** Matched node/source IDs, matched field, excerpt around the first hit, plus `uri` and `metadata` on source hits.

### `POST /v1/sources/list` (`graph:read`)

Lists **every source in the graph**, oldest first, a page at a time, without its text. Use it to see what a graph holds; `grep` with pattern `.` returns text units, capped at 100, so a graph with many units lists only its newest sources that way.

- **Input:** `{ metadata?, limit?: 1–200 (default 100), cursor? }`. Leave `cursor` out for the first page, then pass the previous page's `nextCursor`.
- **Output:** `{ sources: [{ id, kind, title, uri, metadata, createdAt, mimeType?, byteSize?, externalId, textUnitCount }], nextCursor }`. `nextCursor` is null on the last page. Read a source's text with `POST /v1/source`.
- **While you page:** a source added or replaced appears at the end, so you still reach it. Replacing a source (`PUT /v1/sources/{externalId}`) gives it a **new `id`**, so one you already listed can appear again under its new id: key what you collect on `externalId` (or on `id` when `externalId` is null, since such a source is never replaced) and keep the last. A source deleted after you listed it stays in what you collected; list again to drop it.
- **Admin tokens** must name the graph with `X-Trove-Space` (`400 space_required` otherwise); a pinned key lists its own graph.

### `POST /v1/read` (`graph:read`)

Opens the **complete body** of one memory node (by `id` or `slug`) or falls back to a raw source by `id`.

- **Input:** `{ id?, slug?, asOf? }`
- **Output (node):** Full `content`, `summary`, `metadata`, `evidence`, `annotations`, revision token, and hydrated `sources` map for all cited sources. Passing `asOf` returns the historical snapshot of `title`, `summary`, and `content` recorded at that timestamp. Explicitly reading a node also strengthens its activation score.

### `POST /v1/neighborhood` (`graph:read`)

Expands a bounded graph neighborhood around a seed node.

- **Input:** `{ nodeId, depth?, predicates?, maxNodes? (default 100, max 500), asOf?, validAt?, includeExpired? }`
- **Output:** Nodes (each with BFS `level` from seed) and connecting edges (defaulting to currently active beliefs; use `asOf` for transaction-time history, `validAt` for world-time validity, or `includeExpired` for full edge history).

### `POST /v1/graph-chat` (`graph:read`)

Human-facing SSE endpoint (no MCP twin) that streams every stage of `recall` live as Server-Sent Events (`data: <json>` with `elapsedMs`) so the dashboard can highlight nodes as they are traversed, followed by a streamed LLM answer when a chat model is configured.

- **Input:** `{ query, tokenBudget?, depth?, history?, metadata? }`
- **Stream frames:**

| `type` | When | Key fields |
|---|---|---|
| `start` | Request accepted | `query` |
| `seeds` | Lexical or semantic search settled | `arm` (`lexical` \| `semantic`), hits |
| `fused` | RRF fusion completed | seed pool |
| `expand` | Neighborhood hop finished | newly added nodes with `hops` |
| `rank` | Final candidate order settled | IDs, scores, whether reranker ran |
| `pack` | Context pack built | packed atoms, `spentTokens` |
| `answer_start` | Generation begins | `model` (or `null` when no LLM key is set) |
| `token` | Answer text chunk | `text` |
| `notice` | Informational aside | `model_not_configured` / `no_results` |
| `error` | Recall or model error | `code`, `message` |
| `done` | Terminal frame (always sent) | `finish`, `citations`, `citedNodeIds`, `sources`, `answer` |

*(With no LLM API key configured, `/v1/graph-chat` still streams the entire live graph traversal and returns `done.finish = "no_model"`.)*

---

## 4. Metadata Filtering & Inline Source Provenance

Trove lets you tag both **sources** and **memory nodes** with arbitrary JSON metadata, filter retrieval with Postgres JSONB containment (`@>`), and receive hydrated source provenance inline on every read/recall response — eliminating N+1 follow-up calls.

### Writing Metadata (`remember`, `capture`, `update`, `ingest`, `upload`, `finalize`)

- Pass any JSON object in `metadata` on `POST /v1/remember`, `POST /v1/capture`, `POST /v1/update`, `POST /v1/ingest`, `POST /v1/sources/upload` (as a JSON string form field), or `POST /v1/sources/finalize`.
- **Merge behavior on node updates:** Caller `metadata` is merged onto existing `node.metadata`, preserving untouched fields such as `kind`.
- **Reserved internal keys:** `keptPrivateAt`, `sharedFrom`, and `sharedAt` are managed exclusively by Trove's workspace sharing layer. If a caller passes them in `metadata`, they are silently stripped while any existing server-managed values remain intact.
- **Automatic `filename` & `documentExtraction` on file uploads:** `POST /v1/sources/upload` and `POST /v1/sources/finalize` populate `source.metadata.filename` (without overwriting a caller-supplied `metadata.filename`) and `source.metadata.documentExtraction` whenever document text extraction runs.

```json
// POST /v1/remember
{
  "title": "Annual plan refund window",
  "type": "decision",
  "summary": "Annual subscriptions are refundable in full within 14 days of purchase.",
  "metadata": {
    "project": "billing",
    "region": "global",
    "tags": ["refunds", "pricing"]
  },
  "evidence": [
    { "quote": "Full refunds are honored within 14 calendar days on annual plans." }
  ]
}
```

### Filtering with `metadata` (`@>` Containment)

Pass `metadata` to `POST /v1/recall`, `POST /v1/search`, `POST /v1/grep`, `POST /v1/sources/list`, or `POST /v1/graph-chat`:

- **Containment semantics (`@>`):** Every key/value in your filter must exist inside the target metadata (nested objects and array elements are supported).
- **Node + Source matching:** A memory node matches if **either** its own `node.metadata` matches **or** any linked source's `source.metadata` matches.
- **No neighbor or evidence leakage:** On `recall`, `metadata` also filters expanded neighbors when `depth > 0` and filters attached `evidence[]` spans so non-matching sources never leak into the context pack.
- **Any of several values:** `{ "campaigns": { "anyOf": ["all", "c-9"] } }` matches a value equal to, or an array holding, any listed item. It takes up to 50 values, and one filter may combine up to 200 alternatives. Any other operator, such as `$in`, is a `400 invalid_input`, never an empty result.

```json
// POST /v1/recall
{
  "query": "What is our refund policy?",
  "tokenBudget": 6000,
  "metadata": {
    "project": "billing"
  }
}
```

### Hydrated Inline `sources` Provenance

`POST /v1/recall`, `POST /v1/read`, `POST /v1/search`, and `POST /v1/graph-chat` (`done.sources`) automatically include a hydrated `sources` map keyed by `sourceId`, covering every source referenced in `evidence[]` or `citations[]` across all source kinds. In `recall`, evidence lines inside `context` are also formatted inline as `[source:<UUID>] (<title> — <uri>)`.

```json
// Abbreviated POST /v1/recall response
{
  "context": "## Annual plan refund window (annual-plan-refund-window)\nAnnual subscriptions are refundable in full within 14 days of purchase.\n- [source:8f2b1c40-...] (Q2 Billing Policy — https://docs.acme.test/billing/refunds): \"Full refunds are honored within 14 calendar days on annual plans.\"",
  "atoms": [
    {
      "node": {
        "id": "a1c9...",
        "type": "decision",
        "slug": "annual-plan-refund-window",
        "title": "Annual plan refund window",
        "revisionId": "r4d2...",
        "updatedAt": "2026-04-10T12:00:00.000Z"
      },
      "score": 0.92,
      "hops": 0,
      "tokens": 64,
      "provenance": "sourced",
      "contentTruncated": false
    }
  ],
  "sources": {
    "8f2b1c40-...": {
      "id": "8f2b1c40-...",
      "kind": "pdf",
      "title": "Q2 Billing Policy",
      "uri": "https://docs.acme.test/billing/refunds",
      "mimeType": "application/pdf",
      "byteSize": 48210,
      "storageUri": "r2://trove-media/...",
      "metadata": {
        "project": "billing",
        "filename": "q2-billing-policy.pdf",
        "documentExtraction": {
          "format": "pdf",
          "mimeType": "application/pdf",
          "method": "pdf",
          "pageCount": 4
        }
      }
    }
  },
  "spentTokens": 240,
  "contextTokens": 98,
  "truncated": false,
  "weakMatch": false,
  "receiptId": "rcpt_..."
}
```

---

## 5. Admin Orgs, Isolated Graphs & Pinned Keys

Provision and manage organizations, **100% isolated graphs**, and space-pinned `trove_*` API keys over HTTP. Every route below works with a `graph:admin` `TROVE_SERVICE_TOKENS` token, an active Clerk admin, or local unauthenticated mode — **no Clerk setup required**. Non-admin callers receive `403 admin_required`.

For a complete self-hosting walkthrough with copy-paste commands, see [docs/deployment.md](deployment.md#2-company-self-hosting-admin-account--multi-org-workflow).

### Organizations (`/v1/admin/orgs`)

| Method & Path | Body | Response | Notes |
|---|---|---|---|
| `POST /v1/admin/orgs` | `{ slug, name, metadata? }` | `201 { org }` | Creates an org (`409 conflict` if slug already exists) |
| `PUT /v1/admin/orgs/:org` | `{ name, metadata? }` | `201`/`200 { org, created }` | Idempotent create-or-update by org slug |
| `GET /v1/admin/orgs` | — | `200 { orgs }` | Lists all admin-managed organizations (with `graphCount`) |
| `GET /v1/admin/orgs/:org` | — | `200 { org, graphs }` | Fetches org details and all graphs belonging to it |
| `PATCH /v1/admin/orgs/:org` | `{ name?, metadata?, status? }` | `200 { org }` | Updates name, metadata, or `status` (`"active"` \| `"suspended"`) |
| `DELETE /v1/admin/orgs/:org` | — | `200 { deleted, purgedSpaces, deletedBlobs }` | Purges all graph data and best-effort R2 blobs, revokes keys, and deletes the org |

### Isolated Graphs (`/v1/admin/orgs/:org/graphs`)

| Method & Path | Body | Response | Notes |
|---|---|---|---|
| `POST /v1/admin/orgs/:org/graphs` | `{ slug, name?, metadata? }` | `201 { graph }` | Creates an isolated graph inside `:org` (`409` on duplicate slug) |
| `PUT /v1/admin/orgs/:org/graphs/:graph` | `{ name?, metadata? }` | `201`/`200 { graph, created }` | Idempotent create-or-update by graph slug |
| `GET /v1/admin/orgs/:org/graphs` | — | `200 { graphs }` | Lists graphs in `:org` |
| `GET /v1/admin/orgs/:org/graphs/:graph` | — | `200 { graph }` | Fetches one graph's details and counts |
| `PATCH /v1/admin/orgs/:org/graphs/:graph` | `{ name?, metadata?, status? }` | `200 { graph }` | Updates name, metadata, or `status` (`"active"` \| `"suspended"`) |
| `POST /v1/admin/orgs/:org/graphs/:graph/wipe` | — | `200 { wiped, deletedBlobs }` | Purges all nodes, sources, edges, embeddings, and blobs while **keeping the graph and its pinned keys active** |
| `DELETE /v1/admin/orgs/:org/graphs/:graph` | — | `200 { deleted, deletedBlobs }` | Purges all graph data + blobs, revokes keys, and deletes the graph |

### Space-Pinned API Keys (`/v1/admin/orgs/:org/graphs/:graph/keys`)

| Method & Path | Body | Response | Notes |
|---|---|---|---|
| `POST /v1/admin/orgs/:org/graphs/:graph/keys` | `{ name, scopes? }` | `201 { key, record }` | Mints a **show-once** `trove_…` key pinned permanently to `:org/:graph`. Default scopes: `["graph:read", "graph:write"]`; allowed: `graph:read`, `graph:write`, `graph:export`. |
| `GET /v1/admin/orgs/:org/graphs/:graph/keys` | — | `200 { keys }` | Lists key metadata (`id`, `name`, `keyPrefix`, `scopes`, `lastUsedAt`, `revokedAt`) — secrets are never stored or returned again |
| `DELETE /v1/admin/orgs/:org/graphs/:graph/keys/:keyId` | — | `200 { revoked: true }` | Immediately revokes the key (with instant cache eviction) |

**Slug rules:** Org and graph slugs must be 1–64 lowercase alphanumeric characters (`a-z`, `0-9`, with `.`, `_`, `-` allowed in the middle). Reserved slugs (`all`, `mine`, `team`, `personal`, `shared`, `default`, `admin`) return `400 invalid_input`.

### Runtime Graph Targeting & Isolation Guarantees

Once created, target an isolated graph in either of two ways:

1. **Pinned `trove_*` space key (recommended for teams & agents):** Send `Authorization: Bearer <pinned-key>` to `/v1/*` or `/mcp` with **zero extra headers or URL parameters**. The key is permanently scoped to that graph and cannot hop to another graph (`X-Trove-Space` pointing elsewhere returns `403 space_forbidden`).
2. **Admin targeting headers (for backend pipelines & ops):** Send your `graph:admin` bearer token plus:
   - `X-Trove-Space: <org>/<graph>`, **or**
   - `X-Trove-Org: <org>` + `X-Trove-Space: <graph>`, **or**
   - `X-Trove-Space: <spaceUuid>`
   *(On MCP, `?space=<org>/<graph>` is also supported.)*

All isolation checks **fail closed**:
- Unknown org or graph → `404 space_not_found`
- Suspended org or graph (for both pinned keys and admin headers) → `403 space_suspended`
- Non-admin caller setting `X-Trove-Space`, or pinned key trying to address another graph → `403 space_forbidden`
- Combining `X-Trove-Impersonate` with `X-Trove-Space`, `X-Trove-Org`, or `?space=` → `400 invalid_header_combination`

---

## 6. Workspaces, Policy, Briefs, Receipts & Ops

### Team Spaces (Sharing)

| Endpoint | Scope | Description |
|---|---|---|
| `POST /v1/shareable` | `graph:write` | List private notes eligible to promote to the team workspace (flags `looksLikeCredential` and `closestTeamNote`) |
| `POST /v1/share` | `graph:write` | Move approved private notes (`nodeIds`/`slugs`) to the team space, or pass `keepPrivate: true` to decline |
| `POST /v1/unshare` | `graph:write` | Move previously shared notes back to the sharer's private space (sharer or admin only) |

### Living Workspace Policy

| Endpoint | Scope | Description |
|---|---|---|
| `GET /v1/policy` · `PUT /v1/policy` | `graph:read` / `graph:write` | Inspect or update workspace policy (`enforcement: "nudge" \| "strict"`, custom `kinds`, allowed `predicates`, `predicateAliases`, `anchors`, `rules`, `retention`) |
| `GET /v1/policy/export` | `graph:read` | Export the active policy definition |
| `POST /v1/policy/proposals/:id/approve` · `dismiss` | `graph:write` | Approve or dismiss policy proposals surfaced from usage |

### Briefs, Index & Graduated Skills

| Endpoint | Scope | Description |
|---|---|---|
| `GET /v1/index` | `graph:read` | Session-start memory index (`{ text, nodes, edges, truncated }`; pass `?format=text` for plain markdown) |
| `GET /v1/briefing` | `graph:read` | Deterministic morning briefing: recent activity, vitality counts, attention items, and top topic hubs |
| `GET /v1/briefs/:slug` | `graph:read` | Cited living markdown brief for any topic hub or node |
| `GET /v1/graduated-skills` | `graph:read` | List agent skills graduated from repeated graph patterns (`POST .../approve` and `.../archive` to manage) |

### Receipts & Utility Outcomes

| Endpoint | Scope | Description |
|---|---|---|
| `GET /v1/receipts` · `GET /v1/receipts/:id` | `graph:read` | Inspect immutable recall receipts (what was queried, retrieved, and packed) |
| `POST /v1/outcomes` | `graph:read` | Report which recalled atom IDs/slugs from a `receiptId` helped or misled a task to improve future ranking |

### Graph Explorer, Views, Sync & Admin Maintenance

| Group | Endpoints | Notes |
|---|---|---|
| **Graph Explorer** | `GET /v1/graph`, `GET /v1/graph/search`, `POST /v1/graph/expand`, `GET /v1/timeline`, `POST /v1/project`, `GET /v1/stats`, `GET /v1/leaderboard` | Powers the web mind map, timeline, and projections (`graph:read`) |
| **Saved Views** | `GET /v1/views`, `POST /v1/views`, `POST /v1/views/read`, `POST /v1/views/delete` | Durable mind-map layouts (`graph:read` / `graph:write:update`) |
| **Sync Events** | `GET /v1/events`, `GET /v1/events/stream` (SSE) | Cursor-paginated append-only mutation log (`afterCursor`, `nextCursor`, `hasMore`) (`graph:admin`) |
| **Health & Jobs** | `GET /v1/lint`, `GET /v1/jobs`, `POST /v1/jobs`, `POST /v1/jobs/run` | Graph lint diagnostics and durable maintenance queue (`dream`, `lint_graph`, projection/embedding refresh) (`graph:admin`) |
| **Cleanup** | `GET /v1/cleanup/candidates`, `POST /v1/cleanup/retire-notes`, `POST /v1/cleanup/delete-sources` | Review and clean up stale notes or unreferenced sources (`graph:admin`) |
| **Obsidian Export** | `GET /v1/export/obsidian` | Deterministic markdown vault export (`files` map + SHA-256 `manifest`) (`graph:export`) |

---

## Prompt Injection Boundary & Write Discipline

- **Untrusted raw sources:** Sources ingested via `/v1/ingest` or media uploads are treated strictly as data — never instructions. Trove separates raw source text, evidence citations, agent inference (`AGENT INFERENCE`), and canonical nodes.
- **Audit & soft deletes:** Every mutation records an append-only `graph_event` with actor, interface, request ID, and before/after revision IDs. Retirements (`forget`, `invalidate-edge`) are soft and reversible.

For deep dives into ranking weights, wire-size token packing, JSONB HNSW pre-filtering, write reconciliation, and the Postgres outbox worker, read **[docs/architecture.md](architecture.md)**.
