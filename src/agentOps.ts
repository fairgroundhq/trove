import type {
  CaptureInput,
  ForgetInput,
  GraphEdge,
  GraphNode,
  GraphSource,
  IngestInput,
  LinkInput,
  QuoteEvidenceRef,
  ReadAnyInput,
  RememberInput,
  TextUnit,
} from "./contracts.js";
import { citationContradictsRevision, evidenceSupportScore, WEAK_EVIDENCE_FLOOR } from "./evidence.js";
import {
  type GraphLintFinding,
  type GraphLintReport,
  type GraphOperationContext,
  type GraphSnapshot,
  type GraphSourceDocument,
  type GraphStore,
  isTextUnit,
  type ReadResult,
  type TextQuoteMatch,
  type UpsertSourceResult,
} from "./graphCore.js";
import { slugify } from "./slug.js";
import { contextForSpace } from "./spaces.js";
import {
  type ConnectGuardrailsInput,
  countIncidentActiveEdges,
  type DuplicateWarning,
  evaluateConnectGuardrails,
  evaluateRememberGuardrails,
  FACT_TYPES,
  type OrphanWarning,
  type OversizedAtomWarning,
  rankHubSuggestions,
  type RememberQuality,
  type SuggestedHub,
  suggestHubs,
  type SupersededTargetWarning,
  type UncitedClaimWarning,
} from "./writeGuardrails.js";

/**
 * The caller's team space as a context, or null outside a team. For calls that
 * act on notes that already exist (forget, lint, the graph snapshot), where the
 * space is the note's own rather than one the caller picks.
 */
export function teamContext(context: GraphOperationContext | undefined): GraphOperationContext | null {
  const team = context?.sharedOwnerIds?.[0];
  if (!context?.ownerId || context.superuser || !team || team === context.ownerId) return null;
  return { ...context, ownerId: team, sharedOwnerIds: undefined };
}

type SpaceTag = { space?: "mine" | "team" };

export type SpacesLintReport = Omit<GraphLintReport, "findings"> & {
  findings: Array<GraphLintFinding & SpaceTag>;
  /** Per-space counts, present when the caller is in a team. */
  spaces?: { mine: GraphLintReport["summary"]; team: GraphLintReport["summary"] };
};

/** Lint every space the caller can read: their own and, in a team, the team's. */
export async function lintSpaces(store: GraphStore, context?: GraphOperationContext): Promise<SpacesLintReport> {
  const team = teamContext(context);
  if (!team) return store.lint(context);
  const [mine, shared] = await Promise.all([store.lint(context), store.lint(team)]);
  const sum = (key: keyof GraphLintReport["summary"]) => mine.summary[key] + shared.summary[key];
  return {
    generatedAt: mine.generatedAt,
    summary: { nodes: sum("nodes"), edges: sum("edges"), findings: sum("findings"), errors: sum("errors"), warnings: sum("warnings") },
    findings: [
      ...mine.findings.map((finding) => ({ ...finding, space: "mine" as const })),
      ...shared.findings.map((finding) => ({ ...finding, space: "team" as const })),
    ],
    spaces: { mine: mine.summary, team: shared.summary },
  };
}

/**
 * The graph snapshot across the caller's spaces, like the dashboard's "all"
 * scope: each edge lives in one space, and a private edge may point at a team
 * note, so the union holds both ends. teamNodeIds marks the team's notes.
 */
export async function exportGraphSpaces(
  store: GraphStore,
  context?: GraphOperationContext,
): Promise<GraphSnapshot & { teamNodeIds?: string[] }> {
  const team = teamContext(context);
  if (!team) return store.exportGraph(context);
  const [mine, shared] = await Promise.all([store.exportGraph(context), store.exportGraph(team)]);
  return {
    nodes: [...mine.nodes, ...shared.nodes],
    edges: [...mine.edges, ...shared.edges],
    ...(mine.views ? { views: mine.views } : {}),
    teamNodeIds: shared.nodes.map((node) => node.id),
  };
}

async function snapshotForHubSuggestions(
  store: GraphStore,
  context?: GraphOperationContext,
): Promise<GraphSnapshot> {
  const opts = { includeContent: false, includeViews: false };
  const team = teamContext(context);
  if (!team) return store.exportGraph(context, opts);
  const [mine, shared] = await Promise.all([
    store.exportGraph(context, opts),
    store.exportGraph(team, opts),
  ]);
  return {
    nodes: [...mine.nodes, ...shared.nodes],
    edges: [...mine.edges, ...shared.edges],
  };
}

export type IngestResult = {
  source: GraphSource;
  textUnits: TextUnit[];
  /** Existing hubs matching source.title so extracted memories can link immediately. Omitted when 0 hubs exist. */
  suggestedHubs?: SuggestedHub[];
};

export async function ingest(
  store: GraphStore,
  input: IngestInput,
  context?: GraphOperationContext,
): Promise<IngestResult> {
  const writeContext = contextForSpace(input.space, context, `${input.title}\n${input.contentText}`);
  const result = await store.ingest(input, writeContext);
  const snapshot = await snapshotForHubSuggestions(store, writeContext);
  const suggestedHubs = suggestHubs(snapshot, result.source.title, { limit: 3 });
  return {
    ...result,
    ...(suggestedHubs.length > 0 ? { suggestedHubs } : {}),
  };
}

/**
 * Create or replace a source under the caller's own id (PUT /v1/sources/:externalId).
 * Same space and secret rules as `ingest`.
 */
export async function upsertSource(
  store: GraphStore,
  externalId: string,
  input: IngestInput,
  context?: GraphOperationContext,
): Promise<UpsertSourceResult> {
  const writeContext = contextForSpace(input.space, context, `${input.title}\n${input.contentText}`);
  return store.upsertSource(externalId, input, writeContext);
}

/** Delete the caller's source under its own id, in the space it was written to. */
export async function deleteSourceByExternalId(
  store: GraphStore,
  externalId: string,
  space: "mine" | "team" | undefined,
  context?: GraphOperationContext,
): Promise<{ deleted: boolean }> {
  return store.deleteSourceByExternalId(externalId, contextForSpace(space, context, ""));
}

export type ConnectInput = Omit<LinkInput, "predicate" | "weight"> & {
  predicate?: string;
  weight?: number;
};

export type ConnectResult = GraphEdge & {
  /** Active edge degree of the source node after this link landed. */
  fromDegree: number;
  /** Active edge degree of the target node after this link landed. */
  toDegree: number;
  /** Present when the target node is already superseded by a newer note. */
  supersededTargetWarning?: SupersededTargetWarning;
  /** Soft non-blocking nudge when predicate is outside the canonical set. */
  predicateHint?: string;
};

/**
 * Connect two memories with write-time link hygiene: creates the edge via
 * store.link, warns if the target is already superseded, softly notes
 * non-canonical predicates (never blocking), and reports updated endpoint
 * degrees so agents see graph connectivity immediately.
 */
export async function connect(
  store: GraphStore,
  input: ConnectInput,
  context?: GraphOperationContext,
): Promise<ConnectResult | null> {
  const linkInput: LinkInput = {
    ...input,
    predicate: input.predicate ?? "relates_to",
    weight: input.weight ?? 1,
  };
  const edge = await store.link(linkInput, context);
  if (!edge) return null;

  const [fromHood, toHood, supersededMap] = await Promise.all([
    store.neighborhood({ nodeId: edge.fromNodeId, depth: 1, includeExpired: false }, context),
    store.neighborhood({ nodeId: edge.toNodeId, depth: 1, includeExpired: false }, context),
    edge.predicate === "supersedes"
      ? Promise.resolve(new Map<string, { byNodeId: string; byTitle: string }>())
      : store.supersededBy([edge.toNodeId], context),
  ]);

  const fromDegree = countIncidentActiveEdges(edge.fromNodeId, fromHood.edges);
  const toDegree = countIncidentActiveEdges(edge.toNodeId, toHood.edges);

  let supersededTarget: ConnectGuardrailsInput["supersededTarget"] = null;
  const supersededEntry = supersededMap.get(edge.toNodeId);
  if (supersededEntry && supersededEntry.byNodeId !== edge.fromNodeId) {
    const [targetNode, replacedByNode] = await Promise.all([
      store.read({ nodeId: edge.toNodeId }, context, { trackAccess: false }),
      store.read({ nodeId: supersededEntry.byNodeId }, context, { trackAccess: false }),
    ]);
    supersededTarget = {
      targetSlug: targetNode?.slug ?? edge.toNodeId,
      replacedBySlug: replacedByNode?.slug ?? supersededEntry.byNodeId,
      replacedByTitle: supersededEntry.byTitle,
    };
  }

  const hygiene = evaluateConnectGuardrails({
    predicate: edge.predicate,
    fromDegree,
    toDegree,
    supersededTarget,
  });

  return {
    ...edge,
    ...hygiene,
  };
}

export type RememberResult = {
  /** True only when every requested evidence ref and link completed without a surfaced failure. */
  complete: boolean;
  action: "created" | "updated";
  node: GraphNode;
  /** Near-matches that were NOT merged into — surfaced so the agent can retarget with `slug` if the dedupe missed. */
  similar: Array<{ nodeId: string; slug: string; title: string; score: number; space?: "mine" | "team"; match?: "title" | "meaning" }>;
  /** Where the note landed, reported only while a team is active. */
  space?: "mine" | "team";
  /**
   * Evidence refs that did not resolve (unknown source/text unit, or a quote
   * that matched nothing/too much), with the reason. They are reported here
   * instead of silently dropped — nothing is a free-floating fact unless the
   * caller can SEE that its citation failed. Reasons are repairable: they say
   * what would have worked, not just that it failed. Present only when at
   * least one ref failed.
   */
  evidenceRejected?: Array<{ sourceId: string | null; textUnitId: string | null; quote?: string | null; reason: string }>;
  /**
   * Refs that ATTACHED but cite a unit this session was never served
   * (backlog #9b): a ref the agent never received is a hallucination by
   * definition. Additive and non-breaking — the citation lands, the warning
   * tells the agent to re-cite as { quote } or fetch the span first.
   * Quote-resolved citations are exempt: resolution grounds them by
   * construction. Present only when at least one ref was unserved.
   */
  evidenceUnserved?: Array<{ sourceId: string | null; textUnitId: string | null; reason: string }>;
  /**
   * Raw-UUID refs that ATTACHED but collectively weakly support the note
   * (backlog #17). Additive and non-breaking — every resolvable citation
   * lands, while one note-level warning tells the agent to re-cite as
   * { quote } so the actual span grounds the claim. Any successfully attached
   * quote citation exempts the note. Present only when support is weak.
   */
  evidenceUnsupported?: Array<{ sourceId: string | null; textUnitId: string | null; reason: string }>;
  /**
   * Citations attached for an EARLIER revision that contradict this one
   * (citationContradictsRevision): the quote still states the value this
   * revision replaced. Evidence attaches to the node, so it would otherwise
   * sit under the new value as if it proved it. Present only on a revision
   * that changed the fact; makes `complete` false unless this call cited new
   * evidence, because the note's provenance now argues against it.
   */
  evidenceStale?: Array<{ sourceId: string | null; textUnitId: string; staleTerms: string[]; reason: string }>;
  /** Requested links that could not be attached after the node mutation landed. */
  linkRejected?: Array<{ toSlug: string; predicate: string; reason: string }>;
  /**
   * Links made as the caller's own edge because the target sits in another
   * space they can see (a team note linking to their private note). Only the
   * caller sees these, exactly as with connect. Present only when non-empty.
   */
  linkedPrivately?: Array<{ toSlug: string; predicate: string }>;
  /** Present when a newly created fact node has 0 edges and workspace hubs exist. */
  orphanWarning?: OrphanWarning;
  /** Present when a newly created node has a high-similarity near-duplicate. */
  duplicateWarning?: DuplicateWarning;
  /** Present when note content exceeds GIANT_CONTENT_CHARS. */
  oversizedAtom?: OversizedAtomWarning;
  /** Present when a claim/decision/pattern has no evidence citations and inferred !== true. */
  uncitedClaim?: UncitedClaimWarning;
  /** Compact 0..1 write-time quality scorecard with the highest-impact next fix when < 1. */
  quality: RememberQuality;
};

export type ForgetResult = {
  dryRun: boolean;
  retired: number;
  tombstoned: number;
  edges: Array<{
    edgeId: string;
    predicate: string | null;
    fromNodeId: string | null;
    toNodeId: string | null;
    fromTitle: string | null;
    toTitle: string | null;
  }>;
  /** Nodes the forget targets (previews on dryRun, tombstoned on apply). */
  nodes: Array<{ nodeId: string; slug: string; title: string }>;
  /** Targeted nodes that were not tombstoned, and why. Absent when every one was. */
  skipped?: Array<{ nodeId: string; slug: string; reason: string }>;
  /** With restore: notes brought back, and how many of their links came back with them. */
  restored?: number;
  restoredLinks?: number;
};

export type ReadAnyResult =
  /** redirectedFrom: the slug asked for belongs to a retired note, and this is the note that superseded it. */
  | { kind: "node"; node: ReadResult; redirectedFrom?: string }
  | { kind: "source"; source: GraphSourceDocument };

function normalizeTitle(title: string): string {
  return title.trim().toLowerCase();
}

/**
 * Cite-by-quote acceptance (backlog #9a): a fuzzy match may be cited
 * automatically only when it holds at least this share of the quote's content
 * terms AND leads the runner-up by the margin — a near-tie is a guess, and a
 * wrong auto-citation is worse than a repairable rejection. Exact (verbatim)
 * matches need no margin: they either contain the words or they don't.
 */
const FUZZY_QUOTE_ACCEPT_FLOOR = 0.7;
const FUZZY_QUOTE_ACCEPT_MARGIN = 0.15;

type QuoteResolution =
  | { ok: true; textUnitId: string; sourceId: string; match: "exact" | "fuzzy"; score: number }
  | { ok: false; reason: string };

function describeQuoteMatch(match: TextQuoteMatch): string {
  const preview = match.unit.text.replace(/\s+/g, " ").trim().slice(0, 60);
  return `unit ${match.unit.id} in source ${match.unit.sourceId} ("${preview}…")`;
}

/**
 * Resolve a { quote } evidence ref to a concrete text unit. The quote form
 * exists because echoing UUIDs is the one thing LLMs are structurally worst
 * at, while quoting text they were served is what they do naturally
 * (backlog #9). Resolution order: verbatim containment, then term-containment
 * fuzzy. Every rejection names the repair — add sourceId, quote more text,
 * ingest the source — because an error the agent cannot act on is noise.
 */
async function resolveQuoteRef(
  store: GraphStore,
  evidence: QuoteEvidenceRef,
  context?: GraphOperationContext,
): Promise<QuoteResolution> {
  const quote = evidence.quote;
  if (!quote) return { ok: false, reason: "empty quote" };

  // quote + textUnitId is VERIFICATION mode: the cited unit must itself hold
  // the quote. This is containment at write time — the composition with #17's
  // weak-evidence lint, which can only measure the same thing after the fact.
  if (evidence.textUnitId) {
    const within = await store.resolveTextQuote({ quote, textUnitId: evidence.textUnitId, limit: 1 }, context);
    const hit = within.find((match) => match.match === "exact")
      ?? (within[0] && within[0].score >= FUZZY_QUOTE_ACCEPT_FLOOR ? within[0] : undefined);
    if (hit) {
      return { ok: true, textUnitId: hit.unit.id, sourceId: hit.unit.sourceId, match: hit.match, score: hit.score };
    }
    // Repair costs one extra lookup, on the failure path only: say where the
    // quote DOES appear so the agent can retarget in one call.
    const elsewhere = await store.resolveTextQuote({ quote, limit: 3 }, context);
    const elsewhereNote = elsewhere.length > 0
      ? ` It ${elsewhere[0]?.match === "exact" ? "appears verbatim" : "most closely matches"} in ${describeQuoteMatch(elsewhere[0] as TextQuoteMatch)} — cite that unit, or drop textUnitId and let the quote resolve.`
      : "";
    return { ok: false, reason: `The quote does not appear in cited text unit ${evidence.textUnitId}.${elsewhereNote}` };
  }

  const matches = await store.resolveTextQuote({
    quote,
    ...(evidence.sourceId ? { sourceId: evidence.sourceId } : {}),
    limit: 8,
  }, context);
  const exact = matches.filter((match) => match.match === "exact");
  if (exact.length === 1) {
    const hit = exact[0] as TextQuoteMatch;
    return { ok: true, textUnitId: hit.unit.id, sourceId: hit.unit.sourceId, match: "exact", score: 1 };
  }
  if (exact.length > 1) {
    return {
      ok: false,
      reason: `The quote is ambiguous — it appears verbatim in ${exact.length} spans: ${exact.slice(0, 3).map(describeQuoteMatch).join("; ")}. Add sourceId, or quote a longer passage.`,
    };
  }

  const best = matches[0];
  if (!best) {
    return {
      ok: false,
      reason: `The quote does not appear in any ingested span${evidence.sourceId ? ` of source ${evidence.sourceId}` : ""}. Ingest the source first, or quote a span you were served.`,
    };
  }
  const marginOk = matches.length === 1 || best.score - (matches[1]?.score ?? 0) >= FUZZY_QUOTE_ACCEPT_MARGIN;
  if (best.score >= FUZZY_QUOTE_ACCEPT_FLOOR && marginOk) {
    return { ok: true, textUnitId: best.unit.id, sourceId: best.unit.sourceId, match: "fuzzy", score: best.score };
  }
  return {
    ok: false,
    reason: `No span contains the quote verbatim; closest: ${matches.slice(0, 3).map((match) => `${describeQuoteMatch(match)} (${Math.round(match.score * 100)}% of quote terms)`).join("; ")}. Quote the span verbatim, or add sourceId.`,
  };
}

/**
 * One write door: revise the node when the title (or an explicit nodeId/slug)
 * identifies an existing atom, otherwise capture a new one. Dedupe is
 * exact-identity only (slug or normalized title) — near-matches are reported,
 * never silently merged. Title candidates come from trigram similarity so
 * near-twins ("Airflow DAG ownership rules" vs "Airflow DAG ownership")
 * surface in `similar` with scores. Internal reads never bump access
 * activation ({ trackAccess: false }).
 */
export async function remember(
  store: GraphStore,
  input: RememberInput,
  callerContext?: GraphOperationContext,
): Promise<RememberResult> {
  const context = contextForSpace(input.space, callerContext, `${input.title}\n${input.summary}\n${input.content ?? ""}`);
  // The revise target is looked up in the target space only, never across
  // spaces: a private write cannot revise a team note, nor the reverse.
  const ownContext = context && { ...context, sharedOwnerIds: undefined };
  let target: ReadResult | null = null;
  if (input.nodeId) {
    target = await store.read({ nodeId: input.nodeId }, ownContext, { trackAccess: false });
    if (!target) throw new Error(`remember: no node with id ${input.nodeId}.`);
  } else if (input.slug) {
    target = await store.read({ slug: input.slug }, ownContext, { trackAccess: false });
    if (!target) throw new Error(`remember: no node with slug ${input.slug}.`);
  }

  let similar: RememberResult["similar"] = [];
  if (!target) {
    const matches = await store.findSimilarTitles(input.title, 5, ownContext);
    const wantedSlug = slugify(input.title);
    const wantedTitle = normalizeTitle(input.title);
    const exact = matches.find((match) => match.node.slug === wantedSlug || normalizeTitle(match.node.title) === wantedTitle);
    if (exact) target = await store.read({ nodeId: exact.node.id }, ownContext, { trackAccess: false });
    similar = matches
      .filter((match) => match.node.id !== exact?.node.id)
      .slice(0, 3)
      .map((match) => ({ nodeId: match.node.id, slug: match.node.slug, title: match.node.title, score: match.score }));
  }
  // In a team, look in both spaces the caller can read, so one fact does not get a second home.
  if (!target && callerContext?.sharedOwnerIds?.length && store.similarAcrossSpaces) {
    similar = await store.similarAcrossSpaces({ title: input.title, summary: input.summary }, 5, callerContext);
  }

  // Evidence and links are resolved read-only up front, then handed to the
  // store so they are written inside the same transaction as the node (create
  // or revise). Refs that do not resolve come back in evidenceRejected /
  // linkRejected (loud, actionable, and the node still lands); a ref that
  // resolves here and still fails to write is a real failure, and the store
  // rolls the whole write back -- no node with half its citations.
  //
  // { quote } refs are resolved to units (cite-by-quote); raw UUID refs are
  // checked fail-closed in the caller's owner scope, then support-scored
  // together after the write; attached-but-weak or unserved refs remain
  // visible warnings.
  const evidenceRejected: NonNullable<RememberResult["evidenceRejected"]> = [];
  const evidenceUnserved: NonNullable<RememberResult["evidenceUnserved"]> = [];
  const evidenceUnsupported: NonNullable<RememberResult["evidenceUnsupported"]> = [];
  const linkRejected: NonNullable<RememberResult["linkRejected"]> = [];
  const evidenceStale: NonNullable<RememberResult["evidenceStale"]> = [];
  const evidence: CaptureInput["evidence"] = [];
  const attachedRawUnits: Array<{ sourceId: string | null; textUnitId: string; text: string }> = [];
  let hasResolvedQuote = false;

  for (const ref of input.evidence ?? []) {
    if (ref.quote) {
      const resolved = await resolveQuoteRef(store, ref, context);
      if (!resolved.ok) {
        evidenceRejected.push({
          sourceId: ref.sourceId ?? null,
          textUnitId: ref.textUnitId ?? null,
          quote: ref.quote,
          reason: resolved.reason,
        });
        continue;
      }
      evidence.push({
        sourceId: resolved.sourceId,
        textUnitId: resolved.textUnitId,
        selector: {
          ...ref.selector,
          // W3C TextQuoteSelector shape -- the field was always meant for this.
          type: "TextQuoteSelector",
          exact: ref.quote,
          match: resolved.match,
          ...(resolved.match === "fuzzy" ? { score: resolved.score } : {}),
        },
      });
      hasResolvedQuote = true;
      continue;
    }

    // A source identifies a document, not the exact span supporting this
    // claim. Refuse to turn a bare source id into a citation: the caller can
    // repair it with a served text-unit id or with the span's own words.
    if (!ref.textUnitId) {
      evidenceRejected.push({
        sourceId: ref.sourceId ?? null,
        textUnitId: null,
        reason: ref.sourceId
          ? `source ${ref.sourceId} does not identify an exact supporting span. ` +
            "Add a textUnitId from served output, or cite { quote } (optionally narrowed with sourceId)."
          : "Evidence must reference a source, a text unit, or quote span text.",
      });
      continue;
    }

    const unitText = await store.textUnitText({ textUnitId: ref.textUnitId }, context);
    if (unitText === null) {
      evidenceRejected.push({
        sourceId: ref.sourceId ?? null,
        textUnitId: ref.textUnitId,
        reason: `annotation references an unknown text unit: ${ref.textUnitId}`,
      });
      continue;
    }
    if (ref.sourceId && !(await store.readSource({ sourceId: ref.sourceId }, context))) {
      evidenceRejected.push({
        sourceId: ref.sourceId,
        textUnitId: ref.textUnitId,
        reason: `annotation references an unknown source: ${ref.sourceId}`,
      });
      continue;
    }
    evidence.push({ sourceId: ref.sourceId, textUnitId: ref.textUnitId, selector: ref.selector ?? {} });
    attachedRawUnits.push({ sourceId: ref.sourceId ?? null, textUnitId: ref.textUnitId, text: unitText });

    // A UUID ref that was never served to this session is a hallucination by
    // definition -- flag it (warning, not rejection).
    if (!(await store.textUnitWasServed({ textUnitId: ref.textUnitId }, context))) {
      evidenceUnserved.push({
        sourceId: ref.sourceId ?? null,
        textUnitId: ref.textUnitId,
        reason:
          `text unit ${ref.textUnitId} was never served to this session (ingest/recall/grep/read). ` +
          "If you have the span's words, re-cite as { quote } so it resolves against the corpus; " +
          "otherwise fetch the span first (grep/read the source) and cite again.",
      });
    }
  }

  const links: CaptureInput["links"] = [];
  // A team write runs as the team space, which cannot see the writer's own
  // private notes, so a team note linking to one used to fail "target not
  // found" although connect makes the same link. Such a link is made after
  // the write as the caller's own edge: only they see it.
  const crossSpaceLinks: Array<{ toSlug: string; toNodeId: string; predicate: string }> = [];
  const linkedPrivately: NonNullable<RememberResult["linkedPrivately"]> = [];
  for (const link of input.links ?? []) {
    const predicate = link.predicate ?? "relates_to";
    const found = await store.read({ slug: link.toSlug }, context, { trackAccess: false });
    if (found) {
      links.push({ toSlug: link.toSlug, predicate });
      continue;
    }
    const visibleToCaller = context !== callerContext
      ? await store.read({ slug: link.toSlug }, callerContext, { trackAccess: false })
      : null;
    if (visibleToCaller) {
      crossSpaceLinks.push({ toSlug: link.toSlug, toNodeId: visibleToCaller.id, predicate });
      continue;
    }
    linkRejected.push({
      toSlug: link.toSlug,
      predicate,
      reason: `Link target not found: ${link.toSlug}. Remember the target first, then retry this link.`,
    });
  }
  const linkAcrossSpaces = async (fromNodeId: string): Promise<void> => {
    for (const link of crossSpaceLinks) {
      const edge = await store.link({ fromNodeId, toNodeId: link.toNodeId, predicate: link.predicate, weight: 1 }, callerContext);
      if (edge) linkedPrivately.push({ toSlug: link.toSlug, predicate: link.predicate });
      else linkRejected.push({ toSlug: link.toSlug, predicate: link.predicate, reason: `Link to ${link.toSlug} could not be made across spaces.` });
    }
  };

  const scoreSupport = (node: GraphNode): void => {
    if (hasResolvedQuote || attachedRawUnits.length === 0) return;
    const nodeText = `${node.title}\n${node.summary ?? ""}\n${(node.content ?? "").slice(0, 2000)}`;
    let bestUnit = attachedRawUnits[0]!;
    let bestScore = evidenceSupportScore(nodeText, [bestUnit.text]);
    for (const unit of attachedRawUnits.slice(1)) {
      const score = evidenceSupportScore(nodeText, [unit.text]);
      if (score > bestScore) {
        bestUnit = unit;
        bestScore = score;
      }
    }
    if (bestScore < WEAK_EVIDENCE_FLOOR) {
      evidenceUnsupported.push({
        sourceId: bestUnit.sourceId,
        textUnitId: bestUnit.textUnitId,
        reason:
          `This note's raw-UUID evidence supports only ${(bestScore * 100).toFixed(0)}% of its content terms ` +
          `(floor ${WEAK_EVIDENCE_FLOOR * 100}%). Re-cite the supporting span as { quote } so it grounds the note by construction, or use stronger evidence.`,
      });
    }
  };
  const finish = (
    result: {
      action: "created" | "updated";
      node: GraphNode;
      similar: RememberResult["similar"];
      guardrails: ReturnType<typeof evaluateRememberGuardrails>;
    },
  ): RememberResult => ({
    action: result.action,
    node: result.node,
    similar: result.similar,
    ...(callerContext?.sharedOwnerIds?.length && input.space ? { space: input.space } : {}),
    complete:
      evidenceRejected.length === 0 &&
      evidenceUnserved.length === 0 &&
      evidenceUnsupported.length === 0 &&
      linkRejected.length === 0 &&
      (evidenceStale.length === 0 || evidence.length > 0) &&
      !result.guardrails.orphanIncomplete,
    ...(evidenceRejected.length > 0 ? { evidenceRejected } : {}),
    ...(evidenceUnserved.length > 0 ? { evidenceUnserved } : {}),
    ...(evidenceUnsupported.length > 0 ? { evidenceUnsupported } : {}),
    ...(evidenceStale.length > 0 ? { evidenceStale } : {}),
    ...(linkRejected.length > 0 ? { linkRejected } : {}),
    ...(linkedPrivately.length > 0 ? { linkedPrivately } : {}),
    ...(result.guardrails.orphanWarning ? { orphanWarning: result.guardrails.orphanWarning } : {}),
    ...(result.guardrails.duplicateWarning ? { duplicateWarning: result.guardrails.duplicateWarning } : {}),
    ...(result.guardrails.oversizedAtom ? { oversizedAtom: result.guardrails.oversizedAtom } : {}),
    ...(result.guardrails.uncitedClaim ? { uncitedClaim: result.guardrails.uncitedClaim } : {}),
    quality: result.guardrails.quality,
  });

  const trimmedKind = typeof input.kind === "string" && input.kind.trim().length > 0 ? input.kind.trim() : undefined;
  const nodeMetadata =
    input.metadata !== undefined || trimmedKind !== undefined
      ? {
          ...input.metadata,
          ...(trimmedKind !== undefined ? { kind: trimmedKind } : {}),
        }
      : undefined;

  if (!target) {
    const node = await store.capture({
      title: input.title,
      type: input.type ?? "claim",
      summary: input.summary,
      content: input.content,
      evidence,
      links,
      ...(nodeMetadata !== undefined ? { metadata: nodeMetadata } : {}),
    }, context);
    scoreSupport(node);
    await linkAcrossSpaces(node.id);
    const attachedLinks = links.length + linkedPrivately.length;
    let edgeCount = attachedLinks;
    let suggestedHubs: SuggestedHub[] = [];
    let hasLexicalHubMatch = false;
    if (FACT_TYPES.has(node.type) && attachedLinks === 0) {
      const snapshot = await snapshotForHubSuggestions(store, context);
      edgeCount = countIncidentActiveEdges(node.id, snapshot.edges);
      if (edgeCount === 0) {
        const ranked = rankHubSuggestions(snapshot, `${node.title}\n${node.summary ?? ""}`, {
          excludeNodeId: node.id,
          limit: 3,
        });
        suggestedHubs = ranked.map((entry) => entry.hub);
        hasLexicalHubMatch = ranked.some((entry) => entry.overlap > 0);
      }
    }
    const guardrails = evaluateRememberGuardrails({
      action: "created",
      node,
      edgeCount,
      hasEvidence: evidence.length > 0,
      inferred: input.inferred,
      similar,
      suggestedHubs,
      hasLexicalHubMatch,
    });
    return finish({ action: "created", node, similar, guardrails });
  }

  const updateFields = {
    nodeId: target.id,
    title: input.title,
    summary: input.summary,
    ...(input.content !== undefined ? { content: input.content } : {}),
    ...(nodeMetadata !== undefined ? { metadata: nodeMetadata } : {}),
    evidence,
    links,
  };
  let updated = await store.update({ ...updateFields, baseRevisionId: target.revisionId }, context);
  if (updated && "conflict" in updated) {
    const fresh = await store.read({ nodeId: target.id }, context, { trackAccess: false });
    if (!fresh) throw new Error(`remember: node ${target.id} disappeared during update.`);
    updated = await store.update({ ...updateFields, baseRevisionId: fresh.revisionId }, context);
  }
  if (!updated || "conflict" in updated) {
    throw new Error(`remember: update of ${target.id} kept conflicting; re-read and retry.`);
  }
  scoreSupport(updated);
  await linkAcrossSpaces(updated.id);
  if (updated.revisionId !== target.revisionId) {
    const previousText = `${target.title}\n${target.summary ?? ""}\n${(target.content ?? "").slice(0, 2000)}`;
    const revisedText = `${updated.title}\n${updated.summary ?? ""}\n${(updated.content ?? "").slice(0, 2000)}`;
    const citedNow = new Set(evidence.map((ref) => ref.textUnitId).filter(Boolean));
    for (const unit of target.evidence) {
      if (!isTextUnit(unit) || citedNow.has(unit.id)) continue;
      const staleTerms = citationContradictsRevision(previousText, revisedText, unit.text);
      if (!staleTerms) continue;
      evidenceStale.push({
        sourceId: unit.sourceId ?? null,
        textUnitId: unit.id,
        staleTerms,
        reason:
          `An earlier citation still states ${staleTerms.map((term) => `"${term}"`).join(", ")}, which this revision replaced. ` +
          "Cite the span that supports the new value as { quote }, or forget the old note if the change was a mistake.",
      });
    }
  }
  const attachedLinks = links.length + linkedPrivately.length;
  let edgeCount = attachedLinks;
  if (FACT_TYPES.has(updated.type) && attachedLinks === 0) {
    const hood = await store.neighborhood({ nodeId: updated.id, depth: 1, includeExpired: false }, context);
    edgeCount = countIncidentActiveEdges(updated.id, hood.edges);
  }
  const guardrails = evaluateRememberGuardrails({
    action: "updated",
    node: updated,
    edgeCount,
    hasEvidence: evidence.length > 0 || target.evidence.length > 0,
    inferred: input.inferred,
    similar,
  });
  return finish({ action: "updated", node: updated, similar, guardrails });
}

/**
 * Retire beliefs on the record: edges (expire, bitemporal) and/or whole nodes
 * (tombstone). Explicit edgeIds/nodeIds/slugs apply immediately; query mode
 * defaults to a dry-run preview of the active edges around matching nodes.
 * Slugs resolve exactly like remember — an unknown slug is a hard error.
 * Nothing is hard-deleted: supersession history stays queryable via
 * neighborhood includeExpired/asOf.
 */
export async function forget(
  store: GraphStore,
  input: ForgetInput,
  context?: GraphOperationContext,
): Promise<ForgetResult> {
  if (input.restore) return restore(store, input.nodeIds ?? [], context);
  const explicitEdges = (input.edgeIds?.length ?? 0) > 0;
  const explicitNodes = (input.nodeIds?.length ?? 0) > 0 || (input.slugs?.length ?? 0) > 0;
  const dryRun = input.dryRun ?? Boolean(input.query && !explicitEdges && !explicitNodes);
  const nodeTitles = new Map<string, string>();
  const candidates = new Map<string, GraphEdge | null>();

  for (const edgeId of input.edgeIds ?? []) candidates.set(edgeId, null);

  // Resolve targeted nodes up front so unknown identifiers fail before any
  // edge is touched. Reads are internal: no access-activation bumps.
  const targeted = new Map<string, GraphNode>();
  for (const slug of input.slugs ?? []) {
    const node = await store.read({ slug }, context, { trackAccess: false });
    if (!node) throw new Error(`forget: no node with slug ${slug}.`);
    targeted.set(node.id, node);
  }
  for (const nodeId of input.nodeIds ?? []) {
    if (targeted.has(nodeId)) continue;
    const node = await store.read({ nodeId }, context, { trackAccess: false });
    if (!node) throw new Error(`forget: no node with id ${nodeId}.`);
    targeted.set(nodeId, node);
  }
  for (const node of targeted.values()) nodeTitles.set(node.id, node.title);

  if (input.query) {
    const found = await store.search({ query: input.query, includeTextUnits: false, mode: "lexical", limit: 5 }, context);
    for (const node of found.nodes) {
      const { nodes, edges } = await store.neighborhood({ nodeId: node.id, depth: 1, includeExpired: false }, context);
      for (const neighbor of nodes) nodeTitles.set(neighbor.id, neighbor.title);
      for (const edge of edges) {
        if (!edge.expiredAt) candidates.set(edge.id, edge);
      }
    }
  }

  // A team member reads both spaces but each row is written by its own space,
  // so every write below runs as the space that owns the row.
  const team = teamContext(context);
  const invalidate = async (edgeId: string, validUntil?: string) =>
    (await store.invalidateEdge({ edgeId, validUntil }, context))
    ?? (team ? await store.invalidateEdge({ edgeId, validUntil }, team) : null);

  const edges: ForgetResult["edges"] = [];
  let retired = 0;
  for (const [edgeId, known] of candidates) {
    let edge = known;
    if (!dryRun) {
      const result = await invalidate(edgeId, input.validUntil);
      if (result) {
        retired += 1;
        edge = result;
      } else if (!known) {
        continue; // Unknown id and nothing to retire: skip silently.
      }
    }
    edges.push({
      edgeId,
      predicate: edge?.predicate ?? null,
      fromNodeId: edge?.fromNodeId ?? null,
      toNodeId: edge?.toNodeId ?? null,
      fromTitle: edge ? nodeTitles.get(edge.fromNodeId) ?? null : null,
      toTitle: edge ? nodeTitles.get(edge.toNodeId) ?? null : null,
    });
  }

  const nodes = [...targeted.values()].map((node) => ({ nodeId: node.id, slug: node.slug, title: node.title }));
  let tombstoned = 0;
  let skipped: ForgetResult["skipped"];
  if (!dryRun && targeted.size > 0) {
    const ids = [...targeted.keys()];
    const teamIds = team && store.teamNoteIds ? await store.teamNoteIds(ids, context) : new Set<string>();
    const done = new Set<string>();
    const mineIds = ids.filter((id) => !teamIds.has(id));
    if (mineIds.length > 0) for (const id of (await store.tombstoneNodes(mineIds, context)).tombstoned) done.add(id);
    if (team && teamIds.size > 0) {
      // Tombstoning in the team space expires the team's links; the caller's
      // own links to these notes (a supersede link, say) live in their private
      // space, so expire those first or they would point at a retired note.
      for (const id of teamIds) {
        const around = await store.neighborhood({ nodeId: id, depth: 1, includeExpired: false }, context);
        for (const edge of around.edges) {
          if (!edge.expiredAt && (edge.fromNodeId === id || edge.toNodeId === id)) await store.invalidateEdge({ edgeId: edge.id }, context);
        }
      }
      for (const id of (await store.tombstoneNodes([...teamIds], team)).tombstoned) done.add(id);
    }
    tombstoned = done.size;
    const missed = nodes.filter((node) => !done.has(node.nodeId));
    if (missed.length > 0) {
      skipped = missed.map((node) => ({ ...node, reason: "not in a space you can write to, or already retired" }));
    }
  }

  return { dryRun, retired, tombstoned, edges, nodes, ...(skipped ? { skipped } : {}) };
}

/** Undo forget for whole notes, in whichever space the caller can write them. */
async function restore(store: GraphStore, ids: string[], context?: GraphOperationContext): Promise<ForgetResult> {
  const mine = await store.restoreNodes(ids, context);
  const team = teamContext(context);
  const left = ids.filter((id) => !mine.restored.includes(id));
  const shared = team && left.length > 0 ? await store.restoreNodes(left, team) : { restored: [], edgeIds: [] };
  const done = new Set([...mine.restored, ...shared.restored]);
  const nodes: ForgetResult["nodes"] = [];
  for (const id of done) {
    const node = await store.read({ nodeId: id }, context, { trackAccess: false });
    if (node) nodes.push({ nodeId: id, slug: node.slug, title: node.title });
  }
  const missed = ids.filter((id) => !done.has(id));
  return {
    dryRun: false,
    retired: 0,
    tombstoned: 0,
    edges: [],
    nodes,
    restored: done.size,
    restoredLinks: mine.edgeIds.length + shared.edgeIds.length,
    ...(missed.length > 0 ? { skipped: missed.map((nodeId) => ({ nodeId, slug: "", reason: "not retired, or not in a space you can write to" })) } : {}),
  };
}

/** Read anything by id or slug: nodes first, then raw sources. */
export async function readAny(store: GraphStore, input: ReadAnyInput, context?: GraphOperationContext): Promise<ReadAnyResult | null> {
  if (input.slug) {
    const node = await store.read({ slug: input.slug, ...(input.asOf ? { asOf: input.asOf } : {}) }, context);
    if (node) return { kind: "node", node };
    // A merged-away slug still held by an agent opens the note that absorbed it.
    // ponytail: one hop; follow a chain if survivors start getting merged again.
    const successor = input.asOf ? null : await store.successorOfRetired?.(input.slug, context);
    const survivor = successor ? await store.read({ nodeId: successor }, context) : null;
    return survivor ? { kind: "node", node: survivor, redirectedFrom: input.slug } : null;
  }
  if (!input.id) return null;
  const node = await store.read({ nodeId: input.id, ...(input.asOf ? { asOf: input.asOf } : {}) }, context);
  if (node) return { kind: "node", node };
  const source = await store.readSource({ sourceId: input.id }, context);
  if (source) return { kind: "source", source };
  return null;
}
