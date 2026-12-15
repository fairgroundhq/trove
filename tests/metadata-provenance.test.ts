import assert from "node:assert/strict";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { after, describe, it } from "node:test";
import { Client } from "@modelcontextprotocol/client";
import { InMemoryTransport } from "@modelcontextprotocol/server";
import { remember } from "../src/agentOps.js";
import type { AuthContext } from "../src/auth.js";
import { runGraphChat, type GraphChatEvent } from "../src/graphChat.js";
import {
  RESERVED_NODE_METADATA_KEYS,
  matchesMetadataFilter,
  mergeCallerNodeMetadata,
  type SourceSummary,
} from "../src/graphCore.js";
import { createTroveMcpServer } from "../src/mcpTools.js";
import { resolveFinalizeFilename } from "../src/multimodal.js";
import {
  LEGACY_EMBEDDING_LAYOUT,
  grepNodeSql,
  grepUnitSql,
  lexicalNodeSearchSql,
  lexicalUnitSearchSql,
  semanticNodeSearchSql,
  semanticUnitSearchSql,
  type EmbeddingLayout,
} from "../src/pgStore.js";
import { createApp } from "../src/server.js";
import { InMemoryGraphStore } from "../src/store.js";
import { closeStore, insertOwner, isolateDatabase, pgQuery, scriptedModel, suiteStore } from "./helpers.js";

await isolateDatabase("metadata-provenance");

async function collectChatEvents(events: AsyncGenerator<GraphChatEvent>): Promise<GraphChatEvent[]> {
  const out: GraphChatEvent[] = [];
  for await (const event of events) out.push(event);
  return out;
}

describe("matchesMetadataFilter (JSONB @> containment semantics)", () => {
  it("treats undefined, empty, and all-undefined filters as no-ops", () => {
    assert.equal(matchesMetadataFilter(undefined, undefined), true);
    assert.equal(matchesMetadataFilter({}, undefined), true);
    assert.equal(matchesMetadataFilter(undefined, {}), true);
    assert.equal(matchesMetadataFilter({ project: "alpha" }, {}), true);
    assert.equal(matchesMetadataFilter(undefined, { project: undefined }), true);
    assert.equal(matchesMetadataFilter({ project: "alpha" }, { project: undefined }), true);
  });

  it("rejects missing metadata or missing keys for non-empty filters", () => {
    assert.equal(matchesMetadataFilter(undefined, { project: "alpha" }), false);
    assert.equal(matchesMetadataFilter({}, { project: "alpha" }), false);
    assert.equal(matchesMetadataFilter({ project: "alpha" }, { project: "alpha", env: "prod" }), false);
    // Missing key is NOT equivalent to null.
    assert.equal(matchesMetadataFilter({}, { archivedAt: null }), false);
    assert.equal(matchesMetadataFilter({ archivedAt: null }, { archivedAt: null }), true);
  });

  it("enforces strict primitive and null equality", () => {
    const meta = { count: 1, active: false, flag: true, label: "1", nothing: null };
    assert.equal(matchesMetadataFilter(meta, { count: 1, active: false, flag: true, label: "1", nothing: null }), true);
    assert.equal(matchesMetadataFilter(meta, { count: "1" }), false);
    assert.equal(matchesMetadataFilter(meta, { label: 1 }), false);
    assert.equal(matchesMetadataFilter(meta, { active: 0 }), false);
    assert.equal(matchesMetadataFilter(meta, { active: null }), false);
    assert.equal(matchesMetadataFilter(meta, { nothing: false }), false);
  });

  it("supports recursive nested object containment", () => {
    const meta = {
      scope: {
        region: "us-east",
        owner: { team: "payments", tier: 1, pager: true },
      },
      extra: "ignored",
    };
    assert.equal(matchesMetadataFilter(meta, { scope: { region: "us-east" } }), true);
    assert.equal(matchesMetadataFilter(meta, { scope: { owner: { team: "payments" } } }), true);
    assert.equal(matchesMetadataFilter(meta, { scope: { owner: { team: "payments", tier: 1 } } }), true);
    assert.equal(matchesMetadataFilter(meta, { scope: { owner: { team: "payments", tier: 2 } } }), false);
    assert.equal(matchesMetadataFilter(meta, { scope: { owner: { missing: true } } }), false);
    // Object filter must not match a primitive or array value.
    assert.equal(matchesMetadataFilter({ scope: "us-east" }, { scope: { region: "us-east" } }), false);
    assert.equal(matchesMetadataFilter({ scope: [{ region: "us-east" }] }, { scope: { region: "us-east" } }), false);
  });

  it("supports JSONB array containment for primitives and objects", () => {
    const meta = {
      tags: ["payments", "p0", "incident"],
      reviewers: [
        { handle: "alice", role: "lead", approved: true },
        { handle: "bob", role: "security", approved: false },
      ],
    };
    assert.equal(matchesMetadataFilter(meta, { tags: ["p0"] }), true);
    assert.equal(matchesMetadataFilter(meta, { tags: ["incident", "payments"] }), true);
    assert.equal(matchesMetadataFilter(meta, { tags: [] }), true);
    assert.equal(matchesMetadataFilter(meta, { tags: ["p0", "missing"] }), false);
    assert.equal(matchesMetadataFilter({ tags: "p0" }, { tags: ["p0"] }), false);
    // Array of objects: each expected object must be contained by some element.
    assert.equal(matchesMetadataFilter(meta, { reviewers: [{ role: "security" }] }), true);
    assert.equal(
      matchesMetadataFilter(meta, { reviewers: [{ handle: "alice", approved: true }, { role: "security" }] }),
      true,
    );
    assert.equal(matchesMetadataFilter(meta, { reviewers: [{ handle: "alice", approved: false }] }), false);
  });
});

describe("mergeCallerNodeMetadata & reserved keys", () => {
  it("strips reserved internal keys from incoming metadata while preserving existing reserved keys and kind", () => {
    assert.deepEqual([...RESERVED_NODE_METADATA_KEYS], ["keptPrivateAt", "sharedFrom", "sharedAt"]);

    // On create (no existing metadata): reserved keys and undefined values are dropped.
    const created = mergeCallerNodeMetadata(undefined, {
      project: "alpha",
      keptPrivateAt: "2026-01-01T00:00:00Z",
      sharedFrom: "spoof-space",
      sharedAt: "2026-01-01T00:00:00Z",
      dropped: undefined,
    });
    assert.deepEqual(created, { project: "alpha" });
    assert.equal("keptPrivateAt" in created, false);
    assert.equal("sharedFrom" in created, false);
    assert.equal("sharedAt" in created, false);

    // On update: existing reserved keys and kind survive even if caller attempts overwrite.
    const existing = {
      kind: "runbook",
      keptPrivateAt: "2026-02-01T00:00:00Z",
      sharedFrom: "owner-original",
      sharedAt: "2026-02-02T00:00:00Z",
      project: "alpha",
    };
    const updated = mergeCallerNodeMetadata(existing, {
      project: "beta",
      priority: 1,
      keptPrivateAt: "spoofed",
      sharedFrom: "spoofed",
      sharedAt: "spoofed",
      constructor: "bad",
      prototype: "bad",
    });
    assert.deepEqual(updated, {
      kind: "runbook",
      keptPrivateAt: "2026-02-01T00:00:00Z",
      sharedFrom: "owner-original",
      sharedAt: "2026-02-02T00:00:00Z",
      project: "beta",
      priority: 1,
    });
    assert.equal(Object.prototype.hasOwnProperty.call(updated, "constructor"), false);
    assert.equal(Object.prototype.hasOwnProperty.call(updated, "prototype"), false);

    // Explicit non-reserved kind update succeeds.
    const rekinded = mergeCallerNodeMetadata(existing, { kind: "decision" });
    assert.equal(rekinded.kind, "decision");
    assert.equal(rekinded.keptPrivateAt, "2026-02-01T00:00:00Z");
  });
});

describe("caller node metadata, JSONB filtering, and inline source provenance", () => {
  const { store, driver, context, stamp } = suiteStore("metadata-provenance");
  const TOKEN = `quasar${stamp}`;

  after(async () => {
    await closeStore(store);
  });

  it("persists caller metadata via capture, update, and remember while stripping reserved keys", async () => {
    const captured = await store.capture({
      title: `Captured meta node ${TOKEN}`,
      type: "claim",
      summary: `Direct capture with metadata for ${TOKEN}.`,
      evidence: [],
      links: [],
      metadata: {
        project: "capture-proj",
        nested: { env: "prod" },
        keptPrivateAt: "2026-01-01T00:00:00Z",
        sharedFrom: "fake-owner",
        sharedAt: "2026-01-01T00:00:00Z",
      },
    }, context);
    assert.deepEqual(captured.metadata, { project: "capture-proj", nested: { env: "prod" } });

    const updated = await store.update({
      nodeId: captured.id,
      baseRevisionId: captured.revisionId,
      summary: `Updated capture metadata for ${TOKEN}.`,
      metadata: {
        tier: "gold",
        keptPrivateAt: "spoof",
        sharedFrom: "spoof",
        sharedAt: "spoof",
      },
    }, context);
    assert.ok(updated && !("conflict" in updated));
    assert.deepEqual(updated.metadata, {
      project: "capture-proj",
      nested: { env: "prod" },
      tier: "gold",
    });

    // remember() create path: combines caller metadata + kind and strips reserved keys.
    const remTitle = `Remembered meta node ${TOKEN}`;
    const created = await remember(store, {
      title: remTitle,
      type: "decision",
      summary: `Initial remembered decision for ${TOKEN}.`,
      kind: "adr",
      metadata: {
        project: "remember-proj",
        tags: ["architecture", "v2"],
        keptPrivateAt: "spoof",
        sharedFrom: "spoof",
        sharedAt: "spoof",
      },
    }, context);
    assert.equal(created.action, "created");
    assert.deepEqual(created.node.metadata, {
      project: "remember-proj",
      tags: ["architecture", "v2"],
      kind: "adr",
    });

    // remember() update path: merges caller metadata, preserves kind & untouched keys, strips reserved keys.
    const revised = await remember(store, {
      title: remTitle,
      type: "decision",
      summary: `Revised remembered decision for ${TOKEN}.`,
      metadata: {
        reviewed: true,
        sharedAt: "spoof",
      },
    }, context);
    assert.equal(revised.action, "updated");
    assert.deepEqual(revised.node.metadata, {
      project: "remember-proj",
      tags: ["architecture", "v2"],
      kind: "adr",
      reviewed: true,
    });

    // read() and search() both expose node.metadata.
    const readBack = await store.read({ nodeId: revised.node.id }, context);
    assert.ok(readBack);
    assert.deepEqual(readBack.metadata, {
      project: "remember-proj",
      tags: ["architecture", "v2"],
      kind: "adr",
      reviewed: true,
    });

    const searched = await store.search({
      query: `Remembered meta node ${TOKEN}`,
      mode: "lexical",
      includeTextUnits: false,
      limit: 10,
      metadata: { project: "remember-proj", tags: ["v2"] },
    }, context);
    const hit = searched.nodes.find((node) => node.id === revised.node.id);
    assert.ok(hit, "search with matching metadata filter must return the node");
    assert.deepEqual(hit.metadata, readBack.metadata);
  });

  it("filters search, grep, recall (including depth>0 & evidence), and graphChat by metadata and hydrates sources inline", async () => {
    const MARK = `solstice${stamp}`;
    const alphaUri = `https://docs.example.com/${MARK}/alpha-runbook`;
    const betaUri = `https://docs.example.com/${MARK}/beta-runbook`;

    // Two sources with distinct metadata & URIs (plus one URI-less alpha source).
    const alphaSource = await store.ingest({
      kind: "markdown_page",
      title: `Alpha Runbook ${MARK}`,
      uri: alphaUri,
      contentText: [
        `# Alpha ${MARK}`,
        "",
        `The ${MARK} checkout pipeline enforces idempotent ledger commits in us-east.`,
      ].join("\n"),
      metadata: {
        project: "alpha",
        tier: "prod",
        tags: ["payments", "p0"],
        nested: { region: "us-east", owner: "core" },
      },
    }, context);

    const alphaNoUriSource = await store.ingest({
      kind: "paste",
      title: `Alpha Notes ${MARK}`,
      contentText: `Internal ${MARK} alpha memo without an external URL.`,
      metadata: {
        project: "alpha",
        tier: "prod",
        tags: ["memo"],
      },
    }, context);

    const betaSource = await store.ingest({
      kind: "markdown_page",
      title: `Beta Runbook ${MARK}`,
      uri: betaUri,
      contentText: [
        `# Beta ${MARK}`,
        "",
        `The ${MARK} analytics pipeline batches warehouse snapshots in eu-west.`,
      ].join("\n"),
      metadata: {
        project: "beta",
        tier: "staging",
        tags: ["analytics"],
        nested: { region: "eu-west", owner: "data" },
      },
    }, context);

    const alphaUnit = alphaSource.textUnits.find((u) => u.text.includes("idempotent ledger")) ?? alphaSource.textUnits[0]!;
    const alphaNoUriUnit = alphaNoUriSource.textUnits[0]!;
    const betaUnit = betaSource.textUnits.find((u) => u.text.includes("warehouse snapshots")) ?? betaSource.textUnits[0]!;

    // Node A1: matches via node.metadata (no evidence attached).
    const nodeA1 = await store.capture({
      title: `${MARK} alpha metadata node`,
      type: "claim",
      summary: `The ${MARK} alpha service owns checkout retries.`,
      content: `Direct node metadata marks ${MARK} alpha checkout retries as project alpha.`,
      evidence: [],
      links: [],
      metadata: {
        project: "alpha",
        tier: "prod",
        tags: ["payments"],
        nested: { region: "us-east" },
      },
    }, context);

    // Node A2: empty node.metadata, matches via textUnitId -> source.metadata.
    const nodeA2 = await store.capture({
      title: `${MARK} alpha evidence-backed node`,
      type: "claim",
      summary: `The ${MARK} ledger commit guarantee comes from the alpha runbook.`,
      content: `Backed by alpha text unit without repeating metadata on the node.`,
      evidence: [{ sourceId: alphaSource.source.id, textUnitId: alphaUnit.id, selector: {} }],
      links: [],
    }, context);

    // Node A3: empty node.metadata, matches via direct annotation.sourceId -> source.metadata.
    const nodeA3 = await store.capture({
      title: `${MARK} alpha source-annotated node`,
      type: "claim",
      summary: `The ${MARK} alpha memo tracks follow-up action items.`,
      content: `Annotated directly with the URI-less alpha source.`,
      evidence: [],
      links: [],
    }, context);
    await store.annotate({
      sourceId: alphaNoUriSource.source.id,
      nodeId: nodeA3.id,
      motivation: "supports",
      body: {},
      selector: {},
    }, context);

    // Node Mixed: matches project alpha on node.metadata, cites BOTH alpha and beta text units.
    const nodeMixed = await store.capture({
      title: `${MARK} alpha mixed-evidence node`,
      type: "claim",
      summary: `The ${MARK} migration note references both alpha and beta specs.`,
      content: `Cross-referenced note for verifying recall evidence filtering.`,
      evidence: [
        { sourceId: alphaSource.source.id, textUnitId: alphaUnit.id, selector: {} },
        { sourceId: alphaNoUriSource.source.id, textUnitId: alphaNoUriUnit.id, selector: {} },
        { sourceId: betaSource.source.id, textUnitId: betaUnit.id, selector: {} },
      ],
      links: [],
      metadata: { project: "alpha", tier: "prod" },
    }, context);

    // Node B1: belongs to project beta (both node.metadata and beta source).
    const nodeB1 = await store.capture({
      title: `${MARK} beta analytics node`,
      type: "claim",
      summary: `The ${MARK} beta warehouse pipeline runs nightly.`,
      content: `Beta-only analytics details for ${MARK}.`,
      evidence: [{ sourceId: betaSource.source.id, textUnitId: betaUnit.id, selector: {} }],
      links: [],
      metadata: { project: "beta", tier: "staging", tags: ["analytics"] },
    }, context);

    // Node A_neighbor: matching project alpha, distinct vocabulary so only reached via depth-1 expansion.
    const nodeAlphaNeighbor = await store.capture({
      title: `Neighboring failover policy ${stamp}`,
      type: "decision",
      summary: `Failover switches traffic to secondary region automatically.`,
      content: `Linked neighbor belonging to project alpha.`,
      evidence: [],
      links: [],
      metadata: { project: "alpha", tier: "prod" },
    }, context);

    // Node B_neighbor: non-matching project beta, distinct vocabulary, linked directly to A1!
    const nodeBetaNeighbor = await store.capture({
      title: `Unrelated telemetry schema ${stamp}`,
      type: "decision",
      summary: `Warehouse telemetry columns stay partitioned by week.`,
      content: `Linked neighbor belonging to project beta that must NEVER leak into alpha recall.`,
      evidence: [],
      links: [],
      metadata: { project: "beta", tier: "staging" },
    }, context);

    // Connect A1 -> A_neighbor, A1 -> B_neighbor, and A1 -> B1.
    await store.link({ fromNodeId: nodeA1.id, toNodeId: nodeAlphaNeighbor.id, predicate: "relates_to", weight: 1 }, context);
    await store.link({ fromNodeId: nodeA1.id, toNodeId: nodeBetaNeighbor.id, predicate: "relates_to", weight: 1 }, context);
    await store.link({ fromNodeId: nodeA1.id, toNodeId: nodeB1.id, predicate: "relates_to", weight: 1 }, context);

    // 1. search({ query, metadata }): filters BOTH textUnits and nodes, and hydrates sources inline.
    const searchAlpha = await store.search({
      query: MARK,
      mode: "lexical",
      includeTextUnits: true,
      limit: 20,
      metadata: { project: "alpha" },
    }, context);
    const searchAlphaNodeIds = new Set(searchAlpha.nodes.map((n) => n.id));
    assert.ok(searchAlphaNodeIds.has(nodeA1.id), "node matching node.metadata should be returned");
    assert.ok(searchAlphaNodeIds.has(nodeA2.id), "node matching linked text_unit->source.metadata should be returned");
    assert.ok(searchAlphaNodeIds.has(nodeA3.id), "node matching direct annotation.sourceId->source.metadata should be returned");
    assert.ok(searchAlphaNodeIds.has(nodeMixed.id), "alpha mixed-evidence node should be returned");
    assert.equal(searchAlphaNodeIds.has(nodeB1.id), false, "beta node must be excluded by alpha metadata filter");

    assert.ok(searchAlpha.textUnits.length > 0, "matching alpha textUnits should be returned");
    assert.ok(
      searchAlpha.textUnits.every((u) => u.sourceId === alphaSource.source.id || u.sourceId === alphaNoUriSource.source.id),
      "search textUnits must only come from alpha sources",
    );
    assert.ok(searchAlpha.sources, "search must return hydrated sources map");
    for (const unit of searchAlpha.textUnits) {
      const summary: SourceSummary | undefined = searchAlpha.sources[unit.sourceId];
      assert.ok(summary, `search.sources must hydrate source ${unit.sourceId}`);
      assert.equal(summary.id, unit.sourceId);
      assert.equal(summary.metadata.project, "alpha");
    }
    assert.equal(searchAlpha.sources[alphaSource.source.id]?.uri, alphaUri);
    assert.equal(searchAlpha.sources[alphaSource.source.id]?.title, `Alpha Runbook ${MARK}`);

    // Nested + array containment filter on search.
    const searchNested = await store.search({
      query: MARK,
      mode: "lexical",
      includeTextUnits: true,
      limit: 20,
      metadata: { nested: { region: "us-east" }, tags: ["p0"] },
    }, context);
    assert.ok(searchNested.textUnits.length > 0);
    assert.ok(searchNested.textUnits.every((u) => u.sourceId === alphaSource.source.id));
    assert.ok(searchNested.nodes.some((n) => n.id === nodeA2.id));
    assert.equal(searchNested.nodes.some((n) => n.id === nodeB1.id), false);

    // 2. grep({ pattern, metadata }): filters nodes & sources and returns uri + metadata on source hits.
    const grepAlpha = await store.grep({
      pattern: MARK,
      scope: "all",
      caseSensitive: false,
      limit: 50,
      metadata: { project: "alpha" },
    }, context);
    const grepNodeHits = grepAlpha.matches.filter((m) => m.kind === "node");
    const grepSourceHits = grepAlpha.matches.filter((m) => m.kind === "source");
    assert.ok(grepNodeHits.some((m) => m.nodeId === nodeA1.id));
    assert.ok(grepNodeHits.some((m) => m.nodeId === nodeA2.id));
    assert.ok(grepNodeHits.some((m) => m.nodeId === nodeA3.id));
    assert.equal(grepNodeHits.some((m) => m.nodeId === nodeB1.id), false, "grep must exclude beta nodes");
    assert.ok(grepSourceHits.length > 0, "grep must include matching alpha source hits");
    assert.ok(
      grepSourceHits.every((m) => m.sourceId !== betaSource.source.id),
      "grep must exclude beta sources",
    );
    const alphaGrepHit = grepSourceHits.find((m) => m.sourceId === alphaSource.source.id);
    assert.ok(alphaGrepHit);
    assert.equal(alphaGrepHit.uri, alphaUri);
    assert.equal(alphaGrepHit.metadata?.project, "alpha");
    assert.deepEqual(alphaGrepHit.metadata?.tags, ["payments", "p0"]);

    // 3. recall({ query, metadata, depth: 1 }):
    //    - filters seeds
    //    - does NOT leak non-matching neighbor B_neighbor or B1 during depth > 0 expansion
    //    - allows matching neighbor A_neighbor
    //    - filters attached evidence[] so betaUnit is excluded
    //    - hydrates sources map & renders title + uri alongside [source:<UUID>] in context
    const recalled = await store.recall({
      query: `${MARK} alpha checkout ledger`,
      tokenBudget: 8000,
      depth: 1,
      includeEvidence: true,
      metadata: { project: "alpha" },
    }, context);
    const recalledNodeIds = new Set(recalled.atoms.map((a) => a.node.id));
    assert.ok(recalledNodeIds.has(nodeA1.id), "seed A1 must be in recall pack");
    assert.ok(recalledNodeIds.has(nodeAlphaNeighbor.id), "matching alpha neighbor should survive depth-1 expansion");
    assert.equal(recalledNodeIds.has(nodeB1.id), false, "beta node B1 must not leak into alpha recall");
    assert.equal(recalledNodeIds.has(nodeBetaNeighbor.id), false, "beta neighbor must not leak during depth-1 expansion");

    // Edges pointing at excluded beta nodes must be pruned.
    for (const edge of recalled.edges) {
      assert.notEqual(edge.fromNodeId, nodeBetaNeighbor.id);
      assert.notEqual(edge.toNodeId, nodeBetaNeighbor.id);
      assert.notEqual(edge.fromNodeId, nodeB1.id);
      assert.notEqual(edge.toNodeId, nodeB1.id);
    }

    // Evidence must contain alpha units and NEVER leak betaUnit (even though nodeMixed cited betaUnit!).
    assert.ok(recalled.evidence.length > 0, "recall should pack alpha evidence");
    assert.equal(
      recalled.evidence.some((unit) => unit.sourceId === betaSource.source.id),
      false,
      "recall must filter out non-matching beta evidence attached to an alpha node",
    );
    assert.equal(
      recalled.citations.some((c) => c.sourceId === betaSource.source.id),
      false,
      "recall citations must not reference filtered-out beta source",
    );

    // Hydrated sources map covers every evidence & citation sourceId.
    assert.ok(recalled.sources, "recall must include hydrated sources map");
    const citedSourceIds = new Set<string>([
      ...recalled.evidence.map((e) => e.sourceId),
      ...recalled.citations.flatMap((c) => (c.sourceId ? [c.sourceId] : [])),
    ]);
    assert.ok(citedSourceIds.has(alphaSource.source.id));
    for (const sid of citedSourceIds) {
      const summary: SourceSummary | undefined = recalled.sources[sid];
      assert.ok(summary, `recall.sources must contain hydrated entry for ${sid}`);
      assert.equal(summary.id, sid);
      assert.equal(summary.metadata.project, "alpha");
    }
    assert.equal(recalled.sources[alphaSource.source.id]?.title, `Alpha Runbook ${MARK}`);
    assert.equal(recalled.sources[alphaSource.source.id]?.uri, alphaUri);
    assert.equal(recalled.sources[alphaSource.source.id]?.kind, "markdown_page");

    // Context renders title + uri alongside [source:<UUID>] (and omits " — uri" when uri is null).
    assert.ok(
      recalled.context.includes(`[source:${alphaSource.source.id}] (Alpha Runbook ${MARK} — ${alphaUri})`),
      `expected context to render [source:<UUID>] (title — uri), got:\n${recalled.context}`,
    );
    if (citedSourceIds.has(alphaNoUriSource.source.id)) {
      assert.ok(
        recalled.context.includes(`[source:${alphaNoUriSource.source.id}] (Alpha Notes ${MARK})`),
        "URI-less source should render title without trailing dash",
      );
    }

    // 4. read(): hydrates sources map inline for textUnitId-backed citations.
    const readA2 = await store.read({ nodeId: nodeA2.id }, context);
    assert.ok(readA2);
    assert.ok(readA2.sources, "store.read must include hydrated sources map");
    const hydratedA2 = readA2.sources[alphaSource.source.id];
    assert.ok(hydratedA2, "store.read.sources must hydrate textUnitId-backed source");
    assert.equal(hydratedA2.id, alphaSource.source.id);
    assert.equal(hydratedA2.kind, "markdown_page");
    assert.equal(hydratedA2.title, `Alpha Runbook ${MARK}`);
    assert.equal(hydratedA2.uri, alphaUri);
    assert.equal(hydratedA2.metadata.project, "alpha");

    // 5. graphChat: forwards metadata filter and emits hydrated sources in done SSE event.
    const chatEvents = await collectChatEvents(
      runGraphChat(
        store,
        {
          query: `What does ${MARK} say about checkout?`,
          tokenBudget: 6000,
          depth: 1,
          history: [],
          metadata: { project: "alpha" },
        },
        context,
        { model: scriptedModel([`Checkout uses [[${nodeA1.slug}]] and [[${nodeA2.slug}]].`]) },
      ),
    );
    const packEvent = chatEvents.find((e): e is Extract<GraphChatEvent, { type: "pack" }> => e.type === "pack");
    assert.ok(packEvent, "graphChat must emit pack event");
    const packedIds = new Set(packEvent.atoms.map((a) => a.id));
    assert.ok(packedIds.has(nodeA1.id));
    assert.equal(packedIds.has(nodeB1.id), false, "graphChat metadata filter must exclude beta nodes");
    assert.equal(packedIds.has(nodeBetaNeighbor.id), false, "graphChat depth expansion must not leak beta neighbors");

    const doneEvent = chatEvents.find((e): e is Extract<GraphChatEvent, { type: "done" }> => e.type === "done");
    assert.ok(doneEvent, "graphChat must emit terminal done event");
    assert.equal(doneEvent.finish, "ok");
    assert.ok(doneEvent.sources, "done SSE event must include hydrated sources map");
    assert.equal(doneEvent.sources[alphaSource.source.id]?.title, `Alpha Runbook ${MARK}`);
    assert.equal(doneEvent.sources[alphaSource.source.id]?.uri, alphaUri);
    assert.equal(betaSource.source.id in doneEvent.sources, false, "done.sources must not include filtered beta source");

    // 6. MCP recall, read, grep, and remember tools expose metadata filtering/writing and hydrated sources
    //    for non-R2 text/markdown/file sources!
    const server = createTroveMcpServer(store);
    const client = new Client({ name: "metadata-provenance-mcp", version: "0.1.0" });
    const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
    await Promise.all([server.connect(serverTransport), client.connect(clientTransport)]);
    try {
      // MCP remember writes caller metadata and strips reserved keys.
      const mcpRememberRes = await client.request({
        method: "tools/call",
        params: {
          name: "remember",
          arguments: {
            title: `MCP Meta Note ${MARK}`,
            type: "claim",
            summary: `MCP note about ${MARK} alpha services.`,
            metadata: { project: "alpha", sourceTool: "mcp", keptPrivateAt: "spoof" },
          },
        },
      });
      const mcpRememberJson = JSON.parse((mcpRememberRes.content[0] as { text: string }).text) as {
        action: string;
        node: { id: string; metadata?: Record<string, unknown> };
      };
      assert.equal(mcpRememberJson.action, "created");
      assert.deepEqual(mcpRememberJson.node.metadata, { project: "alpha", sourceTool: "mcp" });

      // MCP grep filters by metadata and returns uri + metadata on source hits.
      const mcpGrepRes = await client.request({
        method: "tools/call",
        params: {
          name: "grep",
          arguments: { pattern: MARK, scope: "all", metadata: { project: "alpha" } },
        },
      });
      const mcpGrepJson = JSON.parse((mcpGrepRes.content[0] as { text: string }).text) as {
        matches: Array<{ kind: string; nodeId?: string; sourceId?: string; uri?: string | null; metadata?: Record<string, unknown> }>;
      };
      assert.equal(mcpGrepJson.matches.some((m) => m.nodeId === nodeB1.id), false);
      assert.equal(mcpGrepJson.matches.some((m) => m.sourceId === betaSource.source.id), false);
      const mcpAlphaSrcHit = mcpGrepJson.matches.find((m) => m.kind === "source" && m.sourceId === alphaSource.source.id);
      assert.ok(mcpAlphaSrcHit);
      assert.equal(mcpAlphaSrcHit.uri, alphaUri);
      assert.equal(mcpAlphaSrcHit.metadata?.project, "alpha");

      // MCP read returns hydrated sources for non-R2 markdown source (no mediaAssets).
      const mcpReadRes = await client.request({
        method: "tools/call",
        params: { name: "read", arguments: { id: nodeA2.id } },
      });
      const mcpReadJson = JSON.parse((mcpReadRes.content[0] as { text: string }).text) as {
        kind: string;
        node: { sources?: Record<string, SourceSummary> };
        sources?: Record<string, SourceSummary>;
        mediaAssets?: unknown;
      };
      assert.equal(mcpReadJson.kind, "node");
      assert.equal("mediaAssets" in mcpReadJson, false, "non-R2 markdown source must not emit mediaAssets");
      assert.equal(mcpReadJson.sources?.[alphaSource.source.id]?.title, `Alpha Runbook ${MARK}`);
      assert.equal(mcpReadJson.sources?.[alphaSource.source.id]?.uri, alphaUri);
      assert.equal(mcpReadJson.node.sources?.[alphaSource.source.id]?.kind, "markdown_page");

      // MCP recall forwards metadata filter and returns hydrated sources for non-R2 markdown source.
      const mcpRecallRes = await client.request({
        method: "tools/call",
        params: {
          name: "recall",
          arguments: {
            query: `${MARK} alpha checkout ledger`,
            tokenBudget: 6000,
            depth: 1,
            metadata: { project: "alpha" },
          },
        },
      });
      const mcpRecallJson = JSON.parse((mcpRecallRes.content[0] as { text: string }).text) as {
        atoms: Array<{ node: { id: string } }>;
        sources?: Record<string, SourceSummary>;
        context: string;
        mediaAssets?: unknown;
      };
      assert.equal("mediaAssets" in mcpRecallJson, false, "non-R2 recall should omit mediaAssets");
      assert.equal(mcpRecallJson.atoms.some((a) => a.node.id === nodeB1.id), false);
      assert.equal(mcpRecallJson.atoms.some((a) => a.node.id === nodeBetaNeighbor.id), false);
      assert.equal(mcpRecallJson.sources?.[alphaSource.source.id]?.title, `Alpha Runbook ${MARK}`);
      assert.equal(mcpRecallJson.sources?.[alphaSource.source.id]?.uri, alphaUri);
      assert.ok(mcpRecallJson.context.includes(`[source:${alphaSource.source.id}] (Alpha Runbook ${MARK} — ${alphaUri})`));
    } finally {
      await client.close();
      await server.close();
    }
  });

  it("exposes metadata filtering, caller metadata writes, and inline source hydration over HTTP routes including /v1/graph-chat SSE", async () => {
    const httpStore = new InMemoryGraphStore({ embeddings: null });
    const httpAuth: AuthContext = {
      actorId: "http-tester",
      mode: "token",
      scopes: [
        "graph:read",
        "graph:write",
        "graph:write:capture",
        "graph:write:update",
        "graph:write:ingest",
      ],
      interfaceId: "http",
      requestId: "req-http-meta",
    };
    const app = createApp({
      store: httpStore,
      driver: "memory",
      billingStore: null,
      chatModel: scriptedModel(["The billing webhook retries with backoff."]),
      authorizeRequest: async () => httpAuth,
    });

    const alphaSrc = await httpStore.ingest({
      kind: "file",
      title: "Billing Webhook Spec",
      uri: "file:///specs/billing-webhook.md",
      contentText: "Billing webhook deliveries use exponential backoff across three attempts.",
      metadata: { service: "billing", env: "prod" },
    });
    const betaSrc = await httpStore.ingest({
      kind: "file",
      title: "Search Indexer Spec",
      uri: "file:///specs/search-indexer.md",
      contentText: "Search indexer deliveries use exponential backoff across five attempts.",
      metadata: { service: "search", env: "staging" },
    });

    // POST /v1/capture with caller metadata (and reserved key attempt).
    const capRes = await app.request("/v1/capture", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        title: "Billing webhook backoff",
        type: "claim",
        summary: "Billing webhook uses exponential backoff.",
        evidence: [{ sourceId: alphaSrc.source.id, textUnitId: alphaSrc.textUnits[0]!.id, selector: {} }],
        links: [],
        metadata: { service: "billing", keptPrivateAt: "spoof" },
      }),
    });
    assert.equal(capRes.status, 201);
    const { node: capNode } = (await capRes.json()) as { node: { id: string; revisionId: string; metadata?: Record<string, unknown> } };
    assert.deepEqual(capNode.metadata, { service: "billing" });

    // POST /v1/update merges caller metadata and strips reserved keys.
    const updRes = await app.request("/v1/update", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        nodeId: capNode.id,
        baseRevisionId: capNode.revisionId,
        metadata: { env: "prod", sharedFrom: "spoof" },
      }),
    });
    assert.equal(updRes.status, 200);
    const { node: updNode } = (await updRes.json()) as { node: { metadata?: Record<string, unknown> } };
    assert.deepEqual(updNode.metadata, { service: "billing", env: "prod" });

    // POST /v1/remember creates a second node in another service.
    const remRes = await app.request("/v1/remember", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        title: "Search indexer backoff",
        type: "claim",
        summary: "Search indexer uses exponential backoff.",
        metadata: { service: "search", env: "staging" },
      }),
    });
    assert.equal(remRes.status, 201);

    // POST /v1/read returns hydrated sources inline on the node.
    const readRes = await app.request("/v1/read", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ nodeId: capNode.id }),
    });
    assert.equal(readRes.status, 200);
    const readBody = (await readRes.json()) as {
      node: { metadata?: Record<string, unknown>; sources?: Record<string, SourceSummary> };
    };
    assert.deepEqual(readBody.node.metadata, { service: "billing", env: "prod" });
    assert.equal(readBody.node.sources?.[alphaSrc.source.id]?.uri, "file:///specs/billing-webhook.md");

    // POST /v1/search filters by metadata and hydrates sources.
    const searchRes = await app.request("/v1/search", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: "exponential backoff", mode: "lexical", metadata: { service: "billing" } }),
    });
    assert.equal(searchRes.status, 200);
    const searchBody = (await searchRes.json()) as {
      nodes: Array<{ id: string }>;
      textUnits: Array<{ sourceId: string }>;
      sources?: Record<string, SourceSummary>;
    };
    assert.ok(searchBody.nodes.some((n) => n.id === capNode.id));
    assert.equal(searchBody.nodes.length, 1);
    assert.ok(searchBody.textUnits.every((u) => u.sourceId === alphaSrc.source.id));
    assert.equal(searchBody.sources?.[alphaSrc.source.id]?.title, "Billing Webhook Spec");

    // POST /v1/grep filters by metadata and returns uri + metadata on source hits.
    const grepRes = await app.request("/v1/grep", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ pattern: "exponential backoff", scope: "sources", metadata: { service: "billing" } }),
    });
    assert.equal(grepRes.status, 200);
    const grepBody = (await grepRes.json()) as {
      matches: Array<{ sourceId?: string; uri?: string | null; metadata?: Record<string, unknown> }>;
    };
    assert.equal(grepBody.matches.length, 1);
    assert.equal(grepBody.matches[0]?.sourceId, alphaSrc.source.id);
    assert.equal(grepBody.matches[0]?.uri, "file:///specs/billing-webhook.md");
    assert.equal(grepBody.matches[0]?.metadata?.service, "billing");

    // POST /v1/graph-chat forwards metadata filter and emits hydrated sources in done SSE frame.
    const chatRes = await app.request("/v1/graph-chat", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        query: "How does exponential backoff work?",
        tokenBudget: 4000,
        depth: 1,
        metadata: { service: "billing" },
      }),
    });
    assert.equal(chatRes.status, 200);
    const rawSse = await chatRes.text();
    const frames = rawSse
      .split("\n\n")
      .map((block) => block.trim())
      .filter((block) => block.startsWith("data:"))
      .map((block) => JSON.parse(block.slice("data:".length).trim()) as GraphChatEvent);
    const done = frames.find((f): f is Extract<GraphChatEvent, { type: "done" }> => f.type === "done");
    assert.ok(done, "HTTP /v1/graph-chat SSE must emit done frame");
    assert.equal(done.sources?.[alphaSrc.source.id]?.title, "Billing Webhook Spec");
    assert.equal(done.sources?.[alphaSrc.source.id]?.uri, "file:///specs/billing-webhook.md");
    assert.equal(betaSrc.source.id in (done.sources ?? {}), false);
  });

  it("recall({ metadata, depth: 1 }) checks textUnitId and direct sourceId-only neighbor annotations", async () => {
    const TAG = `depthcheck${stamp}`;

    const matchSrc = await store.ingest({
      kind: "markdown_page",
      title: `Matching Spec ${TAG}`,
      uri: `https://docs.example.com/${TAG}/match`,
      contentText: `Matching source payload for ${TAG} circuit breaker rules.`,
      metadata: { project: "alpha", suite: TAG },
    }, context);
    const matchDirectSrc = await store.ingest({
      kind: "paste",
      title: `Matching Direct Memo ${TAG}`,
      contentText: `Direct source-only memo for ${TAG} escalation paths.`,
      metadata: { project: "alpha", suite: TAG },
    }, context);
    const otherSrc = await store.ingest({
      kind: "markdown_page",
      title: `Non-Matching Spec ${TAG}`,
      uri: `https://docs.example.com/${TAG}/other`,
      contentText: `Unrelated beta payload for ${TAG} billing exports.`,
      metadata: { project: "beta", suite: TAG },
    }, context);

    const seed = await store.capture({
      title: `${TAG} primary seed node`,
      type: "claim",
      summary: `Seed claim ${TAG} for depth-1 evidence neighbor filtering.`,
      evidence: [],
      links: [],
      metadata: { project: "alpha", suite: TAG },
    }, context);

    // Distinct vocabulary on all 4 neighbors so they can ONLY enter via depth-1 expansion,
    // and empty node.metadata so eligibility depends strictly on annotation -> source.metadata.
    const neighborTextUnitMatch = await store.capture({
      title: `Circuit breaker threshold ${stamp}`,
      type: "claim",
      summary: `Trips after five consecutive upstream timeouts.`,
      evidence: [{ sourceId: matchSrc.source.id, textUnitId: matchSrc.textUnits[0]!.id, selector: {} }],
      links: [],
    }, context);
    const neighborTextUnitMismatch = await store.capture({
      title: `Ledger export cadence ${stamp}`,
      type: "claim",
      summary: `Nightly CSV snapshots upload at midnight UTC.`,
      evidence: [{ sourceId: otherSrc.source.id, textUnitId: otherSrc.textUnits[0]!.id, selector: {} }],
      links: [],
    }, context);

    const neighborDirectSourceMatch = await store.capture({
      title: `Escalation rotation handbook ${stamp}`,
      type: "claim",
      summary: `Primary responder pages secondary after ten minutes.`,
      evidence: [],
      links: [],
    }, context);
    await store.annotate({
      sourceId: matchDirectSrc.source.id,
      nodeId: neighborDirectSourceMatch.id,
      motivation: "supports",
      body: {},
      selector: {},
    }, context);

    const neighborDirectSourceMismatch = await store.capture({
      title: `Warehouse retention schedule ${stamp}`,
      type: "claim",
      summary: `Raw parquet partitions expire after ninety days.`,
      evidence: [],
      links: [],
    }, context);
    await store.annotate({
      sourceId: otherSrc.source.id,
      nodeId: neighborDirectSourceMismatch.id,
      motivation: "supports",
      body: {},
      selector: {},
    }, context);

    for (const target of [
      neighborTextUnitMatch,
      neighborTextUnitMismatch,
      neighborDirectSourceMatch,
      neighborDirectSourceMismatch,
    ]) {
      await store.link({ fromNodeId: seed.id, toNodeId: target.id, predicate: "relates_to", weight: 1 }, context);
    }

    const recalled = await store.recall({
      query: `${TAG} primary seed`,
      tokenBudget: 8000,
      depth: 1,
      includeEvidence: true,
      metadata: { project: "alpha", suite: TAG },
    }, context);

    const atomIds = new Set(recalled.atoms.map((a) => a.node.id));
    assert.ok(atomIds.has(seed.id), "seed node must be included");
    assert.ok(atomIds.has(neighborTextUnitMatch.id), "textUnitId-backed matching neighbor must be included");
    assert.equal(atomIds.has(neighborTextUnitMismatch.id), false, "textUnitId-backed non-matching neighbor must be excluded");
    assert.ok(atomIds.has(neighborDirectSourceMatch.id), "direct sourceId-only matching neighbor must be included via evidenceSourceIdsForNodes");
    assert.equal(atomIds.has(neighborDirectSourceMismatch.id), false, "direct sourceId-only non-matching neighbor must be excluded");

    for (const edge of recalled.edges) {
      assert.notEqual(edge.toNodeId, neighborTextUnitMismatch.id);
      assert.notEqual(edge.toNodeId, neighborDirectSourceMismatch.id);
    }
    assert.equal(otherSrc.source.id in (recalled.sources ?? {}), false, "non-matching source must never be hydrated");
  });

  it("enforces cross-tenant and shared-space isolation for readSourcesByIds, metadata filtering, read hydration, and in-memory ingest dedupe", async () => {
    const ISO = `metaiso${stamp}`;
    const sharedMeta = { project: "alpha", isoGroup: ISO };

    let ownerA: string;
    let ownerB: string;
    let teamSpaceId: string;
    if (driver === "postgres") {
      ownerA = await insertOwner(`meta-iso-a-${stamp}@example.com`);
      ownerB = await insertOwner(`meta-iso-b-${stamp}@example.com`);
      const tenantRows = await pgQuery<{ id: string }>(
        "insert into tenant (name) values ($1) returning id",
        [`MetaIsoTeam ${stamp}`],
      );
      const spaceRows = await pgQuery<{ id: string }>(
        "insert into space (tenant_id, kind) values ($1, 'shared') returning id",
        [tenantRows[0]!.id],
      );
      teamSpaceId = String(spaceRows[0]!.id);
    } else {
      ownerA = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
      ownerB = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
      teamSpaceId = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";
    }

    const ctxA = { ...context, ownerId: ownerA };
    const ctxB = { ...context, ownerId: ownerB };
    const ctxTeam = { ...context, ownerId: teamSpaceId };
    const ctxAWithTeam = { ...context, ownerId: ownerA, sharedOwnerIds: [teamSpaceId] };

    const srcA = await store.ingest({
      kind: "markdown_page",
      title: `Owner A Spec ${ISO}`,
      uri: `https://docs.example.com/${ISO}/a`,
      contentText: `Tenant A private spec ${ISO} with identical alpha metadata.`,
      metadata: sharedMeta,
    }, ctxA);
    const srcB = await store.ingest({
      kind: "markdown_page",
      title: `Owner B Spec ${ISO}`,
      uri: `https://docs.example.com/${ISO}/b`,
      contentText: `Tenant B private spec ${ISO} with identical alpha metadata.`,
      metadata: sharedMeta,
    }, ctxB);
    const srcTeam = await store.ingest({
      kind: "markdown_page",
      title: `Team Shared Spec ${ISO}`,
      uri: `https://docs.example.com/${ISO}/team`,
      contentText: `Team shared spec ${ISO} with identical alpha metadata.`,
      metadata: sharedMeta,
    }, ctxTeam);

    // Evidence-backed nodes (no direct node.metadata) so both memory and PG enforce source-owner filtering.
    const nodeA = await store.capture({
      title: `${ISO} tenant A claim`,
      type: "claim",
      summary: `Tenant A claim ${ISO} backed by srcA.`,
      evidence: [{ sourceId: srcA.source.id, textUnitId: srcA.textUnits[0]!.id, selector: {} }],
      links: [],
    }, ctxA);
    const neighborA = await store.capture({
      title: `Tenant A neighbor detail ${stamp}`,
      type: "claim",
      summary: `Private A depth-1 detail backed directly by srcA.`,
      evidence: [],
      links: [],
    }, ctxA);
    await store.annotate({ sourceId: srcA.source.id, nodeId: neighborA.id, motivation: "supports", body: {}, selector: {} }, ctxA);
    await store.link({ fromNodeId: nodeA.id, toNodeId: neighborA.id, predicate: "relates_to", weight: 1 }, ctxA);

    const nodeB = await store.capture({
      title: `${ISO} tenant B claim`,
      type: "claim",
      summary: `Tenant B claim ${ISO} backed by srcB.`,
      evidence: [{ sourceId: srcB.source.id, textUnitId: srcB.textUnits[0]!.id, selector: {} }],
      links: [],
    }, ctxB);
    const neighborB = await store.capture({
      title: `Tenant B neighbor detail ${stamp}`,
      type: "claim",
      summary: `Private B depth-1 detail backed directly by srcB.`,
      evidence: [],
      links: [],
    }, ctxB);
    await store.annotate({ sourceId: srcB.source.id, nodeId: neighborB.id, motivation: "supports", body: {}, selector: {} }, ctxB);
    await store.link({ fromNodeId: nodeB.id, toNodeId: neighborB.id, predicate: "relates_to", weight: 1 }, ctxB);

    const nodeTeam = await store.capture({
      title: `${ISO} team shared claim`,
      type: "claim",
      summary: `Team claim ${ISO} backed by srcTeam.`,
      evidence: [{ sourceId: srcTeam.source.id, textUnitId: srcTeam.textUnits[0]!.id, selector: {} }],
      links: [],
    }, ctxTeam);
    const neighborTeam = await store.capture({
      title: `Team shared neighbor detail ${stamp}`,
      type: "claim",
      summary: `Shared depth-1 detail backed directly by srcTeam.`,
      evidence: [],
      links: [],
    }, ctxTeam);
    await store.annotate({ sourceId: srcTeam.source.id, nodeId: neighborTeam.id, motivation: "supports", body: {}, selector: {} }, ctxTeam);
    await store.link({ fromNodeId: nodeTeam.id, toNodeId: neighborTeam.id, predicate: "relates_to", weight: 1 }, ctxTeam);

    const allSourceIds = [srcA.source.id, srcB.source.id, srcTeam.source.id];

    // 1. readSourcesByIds enforces private vs shared-space readOwnerIds.
    const sourcesA = await store.readSourcesByIds(allSourceIds, ctxA);
    assert.deepEqual(Object.keys(sourcesA), [srcA.source.id]);

    const sourcesB = await store.readSourcesByIds(allSourceIds, ctxB);
    assert.deepEqual(Object.keys(sourcesB), [srcB.source.id]);

    const sourcesATeam = await store.readSourcesByIds(allSourceIds, ctxAWithTeam);
    assert.deepEqual(new Set(Object.keys(sourcesATeam)), new Set([srcA.source.id, srcTeam.source.id]));

    // 2. search({ metadata }) isolates ownerA vs ownerB and includes teamSpaceId via readOwnerIds.
    const searchA = await store.search({
      query: ISO,
      mode: "lexical",
      includeTextUnits: true,
      limit: 20,
      metadata: sharedMeta,
    }, ctxA);
    assert.ok(searchA.nodes.some((n) => n.id === nodeA.id));
    assert.equal(searchA.nodes.some((n) => n.id === nodeB.id || n.id === nodeTeam.id), false);
    assert.ok(searchA.textUnits.length > 0 && searchA.textUnits.every((u) => u.sourceId === srcA.source.id));
    assert.deepEqual(Object.keys(searchA.sources ?? {}), [srcA.source.id]);

    const searchATeam = await store.search({
      query: ISO,
      mode: "lexical",
      includeTextUnits: true,
      limit: 20,
      metadata: sharedMeta,
    }, ctxAWithTeam);
    assert.ok(searchATeam.nodes.some((n) => n.id === nodeA.id));
    assert.ok(searchATeam.nodes.some((n) => n.id === nodeTeam.id));
    assert.equal(searchATeam.nodes.some((n) => n.id === nodeB.id), false);
    assert.equal(searchATeam.textUnits.some((u) => u.sourceId === srcB.source.id), false);
    assert.deepEqual(new Set(Object.keys(searchATeam.sources ?? {})), new Set([srcA.source.id, srcTeam.source.id]));

    // 3. grep({ metadata }) isolates nodes & sources across tenants and exposes team space.
    const grepA = await store.grep({
      pattern: ISO,
      scope: "all",
      caseSensitive: false,
      limit: 50,
      metadata: sharedMeta,
    }, ctxA);
    assert.ok(grepA.matches.some((m) => m.kind === "node" && m.nodeId === nodeA.id));
    assert.equal(grepA.matches.some((m) => m.nodeId === nodeB.id || m.nodeId === nodeTeam.id), false);
    assert.ok(grepA.matches.some((m) => m.kind === "source" && m.sourceId === srcA.source.id));
    assert.equal(grepA.matches.some((m) => m.sourceId === srcB.source.id || m.sourceId === srcTeam.source.id), false);

    const grepATeam = await store.grep({
      pattern: ISO,
      scope: "all",
      caseSensitive: false,
      limit: 50,
      metadata: sharedMeta,
    }, ctxAWithTeam);
    assert.ok(grepATeam.matches.some((m) => m.kind === "node" && m.nodeId === nodeA.id));
    assert.ok(grepATeam.matches.some((m) => m.kind === "node" && m.nodeId === nodeTeam.id));
    assert.equal(grepATeam.matches.some((m) => m.nodeId === nodeB.id || m.sourceId === srcB.source.id), false);
    assert.ok(grepATeam.matches.some((m) => m.kind === "source" && m.sourceId === srcTeam.source.id));

    // 4. recall({ metadata, depth: 1 }) keeps cross-tenant seeds, neighbors, and sources isolated.
    const recallA = await store.recall({
      query: ISO,
      tokenBudget: 8000,
      depth: 1,
      includeEvidence: true,
      metadata: sharedMeta,
    }, ctxA);
    const recallAIds = new Set(recallA.atoms.map((a) => a.node.id));
    assert.ok(recallAIds.has(nodeA.id));
    assert.ok(recallAIds.has(neighborA.id));
    assert.equal(recallAIds.has(nodeB.id) || recallAIds.has(neighborB.id), false);
    assert.equal(recallAIds.has(nodeTeam.id) || recallAIds.has(neighborTeam.id), false);
    assert.equal(srcB.source.id in (recallA.sources ?? {}), false);
    assert.equal(srcTeam.source.id in (recallA.sources ?? {}), false);

    const recallATeam = await store.recall({
      query: ISO,
      tokenBudget: 8000,
      depth: 1,
      includeEvidence: true,
      metadata: sharedMeta,
    }, ctxAWithTeam);
    const recallATeamIds = new Set(recallATeam.atoms.map((a) => a.node.id));
    assert.ok(recallATeamIds.has(nodeA.id));
    assert.ok(recallATeamIds.has(neighborA.id));
    assert.ok(recallATeamIds.has(nodeTeam.id));
    assert.ok(recallATeamIds.has(neighborTeam.id));
    assert.equal(recallATeamIds.has(nodeB.id) || recallATeamIds.has(neighborB.id), false);
    assert.equal(srcB.source.id in (recallATeam.sources ?? {}), false);
    assert.ok(srcA.source.id in (recallATeam.sources ?? {}));
    assert.ok(srcTeam.source.id in (recallATeam.sources ?? {}));

    // 5. read() inline sources hydration respects tenant & shared-space scope.
    const readA = await store.read({ nodeId: nodeA.id }, ctxA);
    assert.equal(readA?.sources?.[srcA.source.id]?.id, srcA.source.id);
    const readTeamAsATeam = await store.read({ nodeId: nodeTeam.id }, ctxAWithTeam);
    assert.equal(readTeamAsATeam?.sources?.[srcTeam.source.id]?.id, srcTeam.source.id);
    const readBAsA = await store.read({ nodeId: nodeB.id }, ctxA);
    assert.equal(readBAsA?.sources?.[srcB.source.id], undefined, "read() must never hydrate another tenant's source");
    if (driver === "postgres") {
      assert.equal(readBAsA, null, "Postgres read() must hide another tenant's node entirely");
    }

    // 6. InMemoryGraphStore.ingest() deduplicates identical text per owner, never across owners.
    const memStore = new InMemoryGraphStore({ embeddings: null });
    const dupText = `Identical ingested text across tenants ${ISO}.`;
    const firstA = memStore.ingest({ kind: "paste", title: "A copy 1", contentText: dupText, metadata: { project: "alpha" } }, ctxA);
    const secondA = memStore.ingest({ kind: "paste", title: "A copy 2", contentText: dupText, metadata: { project: "alpha" } }, ctxA);
    const firstB = memStore.ingest({ kind: "paste", title: "B copy 1", contentText: dupText, metadata: { project: "alpha" } }, ctxB);
    assert.equal(secondA.source.id, firstA.source.id, "same owner ingesting identical text must dedupe");
    assert.notEqual(firstB.source.id, firstA.source.id, "different owner ingesting identical text must get its own source row");
    assert.deepEqual(Object.keys(await memStore.readSourcesByIds([firstA.source.id, firstB.source.id], ctxA)), [firstA.source.id]);
    assert.deepEqual(Object.keys(await memStore.readSourcesByIds([firstA.source.id, firstB.source.id], ctxB)), [firstB.source.id]);
  });

  it("rejects invalid non-object metadata payloads with 400 on /v1/search, /v1/recall, /v1/grep, and /v1/remember", async () => {
    const httpStore = new InMemoryGraphStore({ embeddings: null });
    const httpAuth: AuthContext = {
      actorId: "http-validation-tester",
      mode: "token",
      scopes: ["graph:read", "graph:write", "graph:write:capture"],
      interfaceId: "http",
      requestId: "req-http-invalid-meta",
    };
    const app = createApp({
      store: httpStore,
      driver: "memory",
      billingStore: null,
      authorizeRequest: async () => httpAuth,
    });

    const invalidPayloads: unknown[] = ["bad", [1, 2]];
    const routes: Array<{ path: string; base: Record<string, unknown> }> = [
      { path: "/v1/search", base: { query: "backoff" } },
      { path: "/v1/recall", base: { query: "backoff" } },
      { path: "/v1/grep", base: { pattern: "backoff" } },
      { path: "/v1/remember", base: { title: "Invalid meta", type: "claim", summary: "Summary" } },
    ];

    for (const route of routes) {
      for (const metadata of invalidPayloads) {
        const res = await app.request(route.path, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ ...route.base, metadata }),
        });
        assert.equal(
          res.status,
          400,
          `expected 400 on ${route.path} with metadata=${JSON.stringify(metadata)}, got ${res.status}`,
        );
      }
    }
  });
});

describe("binary upload filename preservation", () => {
  it("resolveFinalizeFilename follows metadata.filename > input.filename > objectKey trailing segment", () => {
    // Explicit metadata.filename always wins.
    assert.equal(
      resolveFinalizeFilename({
        objectKey: "owner-1/up-1/from-key.png",
        filename: "from-input.png",
        metadata: { filename: "from-meta.png" },
      }),
      "from-meta.png",
    );

    // Explicit input.filename wins when metadata.filename is absent or blank.
    assert.equal(
      resolveFinalizeFilename({
        objectKey: "owner-1/up-1/from-key.png",
        filename: "  Board Deck.pdf  ",
        metadata: {},
      }),
      "Board Deck.pdf",
    );
    assert.equal(
      resolveFinalizeFilename({
        objectKey: "owner-1/up-1/from-key.png",
        filename: "explicit.png",
        metadata: { filename: "   " },
      }),
      "explicit.png",
    );

    // Falls back to objectKey trailing segment when filename is omitted.
    assert.equal(
      resolveFinalizeFilename({
        objectKey: "owner-1/up-2/architecture-v2.png",
        metadata: {},
      }),
      "architecture-v2.png",
    );

    // Returns undefined when nothing usable is present.
    assert.equal(resolveFinalizeFilename({ objectKey: "///", metadata: {} }), undefined);
  });

  it("POST /v1/sources/finalize records metadata.filename from filename or objectKey without overwriting caller metadata.filename", async () => {
    const fakeR2 = createServer((req, res) => {
      if (req.method === "HEAD") {
        res.writeHead(200, { "content-length": "2048", "content-type": "image/png" });
        res.end();
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise<void>((resolve) => fakeR2.listen(0, "127.0.0.1", () => resolve()));
    const { port } = fakeR2.address() as AddressInfo;

    const ownerId = "11111111-1111-4111-8111-111111111111";
    const auth: AuthContext = {
      actorId: "finalize-tester",
      mode: "token",
      scopes: ["graph:read", "graph:write", "graph:write:ingest"],
      interfaceId: "http",
      requestId: "req-finalize",
      ownerId,
    };

    const app = createApp({
      store: new InMemoryGraphStore({ embeddings: null }),
      driver: "memory",
      billingStore: null,
      blobConfig: {
        bucket: "trove-test",
        endpoint: `http://127.0.0.1:${port}`,
        accessKeyId: "test-ak",
        secretAccessKey: "test-sk",
        region: "auto",
      },
      authorizeRequest: async () => auth,
    });

    try {
      // 1. Explicit top-level filename is recorded in metadata.filename.
      const resExplicit = await app.request("/v1/sources/finalize", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          objectKey: `${ownerId}/up-1/sanitized-key.png`,
          title: "Explicit filename upload",
          filename: "Original Screenshot.png",
          mimeType: "image/png",
          contentText: "Screenshot text for explicit filename test.",
          metadata: { tag: "ui" },
        }),
      });
      assert.equal(resExplicit.status, 201);
      const bodyExplicit = (await resExplicit.json()) as { source: { metadata?: Record<string, unknown> } };
      assert.equal(bodyExplicit.source.metadata?.filename, "Original Screenshot.png");
      assert.equal(bodyExplicit.source.metadata?.tag, "ui");

      // 2. Omitted filename falls back to trailing objectKey segment.
      const resFallback = await app.request("/v1/sources/finalize", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          objectKey: `${ownerId}/up-2/network-diagram-v3.png`,
          title: "Fallback filename upload",
          mimeType: "image/png",
          contentText: "Diagram text for objectKey fallback test.",
        }),
      });
      assert.equal(resFallback.status, 201);
      const bodyFallback = (await resFallback.json()) as { source: { metadata?: Record<string, unknown> } };
      assert.equal(bodyFallback.source.metadata?.filename, "network-diagram-v3.png");

      // 3. Caller-supplied metadata.filename is never overwritten.
      const resPreserve = await app.request("/v1/sources/finalize", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          objectKey: `${ownerId}/up-3/key-name.png`,
          title: "Caller metadata filename upload",
          filename: "ignored-top-level.png",
          mimeType: "image/png",
          contentText: "Diagram text for caller metadata preservation test.",
          metadata: { filename: "caller-wins.png", project: "alpha" },
        }),
      });
      assert.equal(resPreserve.status, 201);
      const bodyPreserve = (await resPreserve.json()) as { source: { metadata?: Record<string, unknown> } };
      assert.equal(bodyPreserve.source.metadata?.filename, "caller-wins.png");
      assert.equal(bodyPreserve.source.metadata?.project, "alpha");
    } finally {
      await new Promise<void>((resolve, reject) => fakeR2.close((err) => (err ? reject(err) : resolve())));
    }
  });
});

describe("PgGraphStore SQL builders with JSONB metadata filtering", () => {
  const convertedLayout: EmbeddingLayout = {
    vectorType: "halfvec",
    tenantColumn: true,
    tenantReady: true,
  };

  it("keeps unfiltered SQL builders unchanged and free of JSONB @> clauses", () => {
    for (const vectors of ["computed", "stored"] as const) {
      const lexNode = lexicalNodeSearchSql(vectors, false);
      assert.doesNotMatch(lexNode, /@>|::jsonb/);
      assert.doesNotMatch(lexNode, /\$9\b/);

      const lexUnit = lexicalUnitSearchSql(vectors, false);
      assert.doesNotMatch(lexUnit, /@>|::jsonb/);
      assert.doesNotMatch(lexUnit, /\$6\b/);
    }

    const semNode = semanticNodeSearchSql(1, LEGACY_EMBEDDING_LAYOUT, false);
    assert.doesNotMatch(semNode, /@>|::jsonb/);
    assert.doesNotMatch(semNode, /\$11\b/);

    const semUnit = semanticUnitSearchSql(LEGACY_EMBEDDING_LAYOUT, false);
    assert.doesNotMatch(semUnit, /@>|::jsonb/);
    assert.doesNotMatch(semUnit, /\$7\b/);

    const grepNode = grepNodeSql("~*", true, false);
    assert.doesNotMatch(grepNode, /@>|::jsonb/);
    assert.doesNotMatch(grepNode, /\$6\b/);

    const grepUnit = grepUnitSql("~*", true, false);
    assert.doesNotMatch(grepUnit, /@>|::jsonb/);
    assert.doesNotMatch(grepUnit, /\$6\b/);
    // Even unfiltered, grepUnitSql selects s.uri and s.metadata for provenance.
    assert.match(grepUnit, /s\.uri,\s*s\.metadata/);
  });

  it("injects JSONB @> containment clauses with accurate parameter numbering when hasMetadataFilter = true", () => {
    for (const vectors of ["computed", "stored"] as const) {
      const lexNode = lexicalNodeSearchSql(vectors, true);
      assert.match(lexNode, /jsonb_array_elements\(\$9::jsonb\) as mf\(alt\) where n\.metadata @> mf\.alt/);
      assert.match(lexNode, /jsonb_array_elements\(\$9::jsonb\) as mf\(alt\) where s_m\.metadata @> mf\.alt/);

      const lexUnit = lexicalUnitSearchSql(vectors, true);
      assert.match(lexUnit, /join source s on s\.id = tu\.source_id/);
      assert.match(lexUnit, /jsonb_array_elements\(\$6::jsonb\) as mf\(alt\) where s\.metadata @> mf\.alt/);
    }

    // Semantic node search injects the metadata filter inside the HNSW probe (candidates CTE)
    // for both legacy and tenantReady converted layouts.
    const semNodeLegacy = semanticNodeSearchSql(1, LEGACY_EMBEDDING_LAYOUT, true);
    assert.match(semNodeLegacy, /jsonb_array_elements\(\$11::jsonb\) as mf\(alt\) where n\.metadata @> mf\.alt/);
    assert.match(semNodeLegacy, /jsonb_array_elements\(\$11::jsonb\) as mf\(alt\) where s_m\.metadata @> mf\.alt/);

    const semNodeConverted = semanticNodeSearchSql(2, convertedLayout, true);
    assert.match(semNodeConverted, /join node_revision nr on nr\.id = e\.owner_id/);
    assert.match(semNodeConverted, /join node n on n\.id = nr\.node_id/);
    assert.match(semNodeConverted, /jsonb_array_elements\(\$12::jsonb\) as mf\(alt\) where n\.metadata @> mf\.alt/);
    assert.match(semNodeConverted, /jsonb_array_elements\(\$12::jsonb\) as mf\(alt\) where s_m\.metadata @> mf\.alt/);

    // Semantic unit search joins source and filters s.metadata @> $7::jsonb inside the HNSW probe.
    for (const layout of [LEGACY_EMBEDDING_LAYOUT, convertedLayout]) {
      const semUnit = semanticUnitSearchSql(layout, true);
      assert.match(semUnit, /join source s on s\.id = tc\.source_id/);
      assert.match(semUnit, /jsonb_array_elements\(\$7::jsonb\) as mf\(alt\) where s\.metadata @> mf\.alt/);
    }

    // Grep node & unit SQL adjust metadata param index based on prefilter flag ($6 vs $5).
    const grepNodePrefilter = grepNodeSql("~*", true, true);
    assert.match(grepNodePrefilter, /jsonb_array_elements\(\$6::jsonb\) as mf\(alt\) where n\.metadata @> mf\.alt/);
    assert.match(grepNodePrefilter, /jsonb_array_elements\(\$6::jsonb\) as mf\(alt\) where s_m\.metadata @> mf\.alt/);

    const grepNodeNoPrefilter = grepNodeSql("~*", false, true);
    assert.match(grepNodeNoPrefilter, /jsonb_array_elements\(\$5::jsonb\) as mf\(alt\) where n\.metadata @> mf\.alt/);
    assert.match(grepNodeNoPrefilter, /jsonb_array_elements\(\$5::jsonb\) as mf\(alt\) where s_m\.metadata @> mf\.alt/);

    const grepUnitPrefilter = grepUnitSql("~*", true, true);
    assert.match(grepUnitPrefilter, /jsonb_array_elements\(\$6::jsonb\) as mf\(alt\) where s\.metadata @> mf\.alt/);

    const grepUnitNoPrefilter = grepUnitSql("~*", false, true);
    assert.match(grepUnitNoPrefilter, /jsonb_array_elements\(\$5::jsonb\) as mf\(alt\) where s\.metadata @> mf\.alt/);
  });
});
