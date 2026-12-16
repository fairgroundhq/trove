import { createHash } from "node:crypto";
import { isAnyOfOperator } from "./contracts.js";
import type {
  AnnotateInput,
  CaptureInput,
  CreateViewInput,
  DeleteViewInput,
  EnqueueJobInput,
  EventFeedInput,
  GraphAnnotation,
  GraphEdge,
  GraphJobKind,
  GraphJobStatus,
  GraphNode,
  GraphSource,
  GraphSourceSummary,
  GraphView,
  GrepInput,
  IngestInput,
  InvalidateEdgeInput,
  LinkInput,
  ListJobsInput,
  ListViewsInput,
  NeighborhoodInput,
  ProjectInput,
  ReadInput,
  ReadViewInput,
  RecallInput,
  RunJobInput,
  SearchInput,
  ShareableInput,
  ShareInput,
  TextUnit,
  UpdateInput,
} from "./contracts.js";
import type { TemporalScope } from "./temporalScope.js";
import type { LeaderboardEntry, LeaderboardOptions } from "./leaderboard.js";
import { classifyNodeVitality, type VitalityState } from "./vitality.js";

export type { LeaderboardEntry, LeaderboardOptions };

export type MaybePromise<T> = T | Promise<T>;

/**
 * Thrown by both store drivers when an annotation references a source, text
 * unit, or node that does not exist (Postgres surfaces it as FK violation
 * 23503; the in-memory driver checks explicitly). Callers — remember above
 * all — must be able to tell "this citation is bogus" apart from real
 * failures, so the distinction is a named error, never a swallowed catch.
 */
export class UnknownEvidenceReferenceError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "UnknownEvidenceReferenceError";
  }
}

/**
 * Thrown by both store drivers when a write would give one (from, to,
 * predicate) triple two versions that are true at the same world-time
 * instant, or would end a version before it began. Postgres enforces this
 * with the edge_valid_range_excl exclusion constraint and the
 * edge_valid_range_check check; the drivers check first so the refusal can
 * name the edge that owns the overlapping interval. Callers get a refusal,
 * never a silently clamped validFrom.
 */
export class EdgeValidityConflictError extends Error {
  /** Null only when a concurrent writer won the race and its row is not yet visible. */
  readonly conflictingEdgeId: string | null;

  constructor(message: string, conflictingEdgeId: string | null) {
    super(message);
    this.name = "EdgeValidityConflictError";
    this.conflictingEdgeId = conflictingEdgeId;
  }
}

export type GraphEvent = {
  id: string;
  action: string;
  entityTable: string;
  entityId: string;
  actorId: string | null;
  actorHandle: string | null;
  interfaceId: string | null;
  requestId: string | null;
  createdAt: string;
};

export type GraphEventFeed = {
  events: GraphEvent[];
  nextCursor: string | null;
  hasMore: boolean;
};

/**
 * Whole-log rollups for the dashboard. Computed by aggregation, never by
 * paging the feed: the log outgrows any page budget, and a walk that stops
 * early silently reports zero for the days it never reached.
 */
export type GraphEventStats = {
  /** Every non-smoke event for this owner — not a page of them. */
  total: number;
  /** UTC day buckets, ascending. Days with no events are absent, not zero. */
  perDay: Array<{ date: string; total: number; writes: number }>;
  actions: Array<{ key: string; count: number }>;
};

/**
 * Memories per day, by the day each one was first written.
 *
 * The dashboard's timeline plotted sources, which is the rarest thing a person
 * does here: it read 0 or 1 on almost every day while the graph itself held
 * fifteen hundred atoms. Atoms are what `remember` writes and what recall
 * finds, so they are what a memory timeline is about.
 *
 * Dated by first write, never by `updated_at`: revising a March note today
 * must not move it to today, or the chart quietly rewrites its own history
 * every time anything is edited. Live nodes only, so the series always sums to
 * the node count the rest of the dashboard reports.
 */
export type MemoryDay = { date: string; memories: number };

/** Per-node type and first-write timestamp for real composition timeline bucketing. */
export type MemoryTimestamp = { id: string; type: GraphNode["type"]; createdAt: string };

/**
 * Row counts for the two owner types the embedding backfill touches.
 *
 * `GraphJob.result` is an untyped `Record<string, unknown>`, so producer and
 * consumer were never checked against each other — that is how `Number(object)`
 * -> NaN compiled silently and stalled the drain loop. Anything reading a
 * refresh_embeddings result should narrow through these types rather than
 * re-deriving the shape.
 */
/**
 * What a refresh_embeddings run counts. `textChunks`, not text units, since
 * migration 020: the vector index is built on chunks (buildTextChunks) and the
 * per-line vectors are being retired.
 */
export type EmbeddingCounts = { nodeRevisions: number; textChunks: number };

export type RefreshEmbeddingsResult =
  | {
      status: "refreshed";
      ownerId: string | null;
      missingBefore: EmbeddingCounts;
      embedded: EmbeddingCounts;
      /** Sources converted from units-only to chunked by this run. */
      chunkedSources: number;
      /** Per-line vectors deleted because their source's chunks are indexed. */
      retiredTextUnitVectors: number;
      provider: string;
      model: string;
    }
  | {
      status: "skipped_no_embedding_provider";
      ownerId: string | null;
      missing: EmbeddingCounts;
      chunkedSources: number;
      provider: string;
      model: string;
    };

export type GraphJob = {
  id: string;
  kind: GraphJobKind;
  status: GraphJobStatus;
  priority: number;
  payload: Record<string, unknown>;
  result: Record<string, unknown> | null;
  error: string | null;
  dedupeKey: string | null;
  /**
   * Set only on the job returned by an enqueue that JOINED an existing
   * pending/running row with the same dedupe key — never stored, never set on
   * a freshly created row. Callers can therefore tell "my enqueue created
   * work" from "my enqueue was absorbed" (backlog #7: absorption is correct
   * for genuinely global maintenance, but it must be observable).
   */
  dedupeJoined?: boolean;
  /**
   * app_user.id the job belongs to: stamped from the enqueuing context the way
   * every other write stamps its rows. NULL is global/operator work (an
   * unscoped context, or the background worker) and is listed only to
   * unscoped readers, never to a scoped user.
   */
  ownerId: string | null;
  attempts: number;
  createdAt: string;
  updatedAt: string;
  startedAt: string | null;
  finishedAt: string | null;
};

export type GraphOperationContext = {
  actorId?: string;
  interfaceId?: string;
  requestId?: string;
  /** space.id this operation reads/writes as. Absent → see-all (superuser). */
  ownerId?: string | undefined;
  /** Shared spaces (workspaces) this caller may also read. Never written to through this context. */
  sharedOwnerIds?: string[] | undefined;
  /** Bypass owner scoping entirely (auth-disabled local/CI, maintenance jobs). */
  superuser?: boolean | undefined;
};

/**
 * Resolve the owner scope for a store operation.
 * - `scoped: false` — no owner filter (superuser, or no context supplied, e.g.
 *   maintenance jobs and internal callers). Writes stamp owner_id = NULL.
 * - `scoped: true` — writes stamp and mutate only `ownerId`; a scoped-but-null
 *   owner matches nothing, so an authed request that failed to resolve an owner
 *   fails closed.
 * - `readOwnerIds` — `ownerId` plus its shared spaces. Only the agent-facing
 *   read paths (search, recall, read, grep, neighborhood, evidence) use it;
 *   listings, lint, export, jobs and every write use `ownerId` alone.
 */
export type OwnerScope = { scoped: boolean; ownerId: string | null; readOwnerIds: string[] };

export function ownerScope(context?: GraphOperationContext): OwnerScope {
  // Scoping requires an explicit owner. No context, superuser, or a context
  // without an ownerId (internal/maintenance callers) all see the whole graph.
  // Every authenticated user credential carries an ownerId, so real requests
  // are always scoped; only trusted operator/internal paths reach see-all.
  if (!context || context.superuser || !context.ownerId) return { scoped: false, ownerId: null, readOwnerIds: [] };
  const shared = (context.sharedOwnerIds ?? []).filter((id) => id !== context.ownerId);
  return { scoped: true, ownerId: context.ownerId, readOwnerIds: [context.ownerId, ...shared] };
}

/** A text unit matching a quoted span (backlog #9a — cite by quote). */
export type TextQuoteMatch = {
  unit: TextUnit;
  /** exact: the quote appears verbatim (case-insensitive); fuzzy: term containment only. */
  match: "exact" | "fuzzy";
  /** 1 for exact; for fuzzy, the share of the quote's content terms the unit contains (0..1). */
  score: number;
};

export type SourceSummary = GraphSourceSummary;

export type GraphSourceOverview = GraphSource & {
  metadata: Record<string, unknown>;
};

/** One source as POST /v1/sources/list shows it: no text, with the caller's id for it and how many text units it holds. */
export type ListedSource = GraphSourceOverview & {
  externalId: string | null;
  textUnitCount: number;
};

/**
 * Where a page of POST /v1/sources/list ends: the last source's place in the
 * store's order and its id. Sources are listed oldest first (Postgres by exact
 * creation time, the memory store by insertion), so one added or replaced
 * while a caller pages lands after every cursor already handed out, and the
 * caller still reaches it.
 */
export type SourceCursor = { at: string; id: string };

export type ListSourcesQuery = {
  metadata?: Record<string, unknown> | undefined;
  limit: number;
  after: SourceCursor | null;
};

export type ListSourcesResult = {
  sources: ListedSource[];
  /** Pass back as `cursor` for the next page; null on the last one. */
  nextCursor: string | null;
};

export function encodeSourceCursor(cursor: SourceCursor): string {
  return Buffer.from(JSON.stringify([cursor.at, cursor.id]), "utf8").toString("base64url");
}

/** The cursor a caller sent back, or null when it is not one Trove handed out. */
export function decodeSourceCursor(raw: string): SourceCursor | null {
  try {
    const value: unknown = JSON.parse(Buffer.from(raw, "base64url").toString("utf8"));
    if (!Array.isArray(value) || value.length !== 2) return null;
    const [at, id] = value;
    return typeof at === "string" && typeof id === "string" && at && id ? { at, id } : null;
  } catch {
    return null;
  }
}

export type GraphSourceDocument = GraphSource & {
  metadata: Record<string, unknown>;
  contentText: string;
};

export type GraphDocument = {
  uri: string;
  title: string;
  contentText: string;
  segmentCount: number;
};

export type ReadResult = GraphNode & {
  evidence: Array<TextUnit | GraphSource>;
  annotations: GraphAnnotation[];
  sources?: Record<string, SourceSummary>;
};

/**
 * A node hit from search. `distance` is the cosine distance the semantic arm
 * computed for this hit (query ↔ node-revision embedding, min over the
 * dual-embed vectors) — present only when the semantic arm produced or
 * co-produced the hit. Lexical-only hits carry no distance: ts_rank is a
 * different metric that does not compare with cosine distance, so consumers
 * must treat `undefined` as "unknown", not as "far". Reconciliation (#27) is
 * the primary consumer: it gates judge calls on this number.
 */
export type SearchResultNode = GraphNode & { distance?: number };

export type SearchResult = {
  nodes: SearchResultNode[];
  textUnits: TextUnit[];
  sources?: Record<string, SourceSummary>;
};

/**
 * Which retrieval arm produced a hit.
 *
 * "grep" is declared and never emitted by hybrid search: recall's seed pool is
 * the lexical + semantic fusion and nothing else. It has a name here so the
 * day a literal-substring arm joins that pool the wire protocol in
 * src/graphChat.ts does not need a version bump to carry it.
 */
export type SearchArm = "lexical" | "semantic" | "grep";

/**
 * Watch hybrid search's arms resolve individually.
 *
 * `search` returns one fused list, which is the right answer for every caller
 * that wants results and the wrong one for a caller that wants to SHOW the
 * retrieval happening: RRF hides which arm found what, and when. The observer
 * is called once per arm that actually ran, at the moment that arm's own
 * promise settles — never replayed, never reordered, and never synthesized for
 * an arm that did not run. Fire-and-forget: an observer that throws must not
 * fail the search that was carrying it.
 */
export type SearchObserver = { onArm?: (arm: SearchArm, nodes: SearchResultNode[]) => void };

/** A neighborhood node carries its true BFS depth from the seed (seed = 0). */
export type NeighborhoodNode = GraphNode & { level: number };

export type NeighborhoodResult = {
  nodes: NeighborhoodNode[];
  edges: GraphEdge[];
};

export type GrepMatch = {
  kind: "node" | "source";
  nodeId?: string;
  slug?: string;
  sourceId?: string;
  textUnitId?: string;
  ordinal?: number;
  title: string;
  uri?: string | null;
  metadata?: Record<string, unknown>;
  field: "title" | "summary" | "content" | "text";
  excerpt: string;
};

export type GrepResult = {
  matches: GrepMatch[];
  truncated: boolean;
};

export type GraphSnapshot = {
  nodes: GraphNode[];
  edges: GraphEdge[];
  views?: GraphView[];
};

export interface GraphTotals {
  nodes: number;
  edges: number;
  review: number;
  orphans: number;
  byType: Record<string, number>;
}

export type GraphSkeletonNode = {
  id: string;
  type: GraphNode["type"];
  slug: string;
  title: string;
  updatedAt: string;
  accessCount: number;
  lastAccessedAt: string | null;
  degree: number;
  vitality: VitalityState;
};

export type GraphSkeletonEdge = {
  id: string;
  fromNodeId: string;
  toNodeId: string;
  predicate: string;
  weight: number;
};

export type GraphSkeletonOptions = {
  limit?: number;
  focus?: string;
};

export type GraphSkeletonResult = {
  nodes: GraphSkeletonNode[];
  edges: GraphSkeletonEdge[];
  truncated: boolean;
  totals: GraphTotals;
};

export type SearchGraphStubsOptions = {
  q: string;
  limit?: number;
};

export type ExpandGraphOptions = {
  focus?: string;
  ids?: string[];
  depth?: 1 | 2;
  limit?: number;
};

export type ExpandGraphResult = {
  nodes: GraphSkeletonNode[];
  edges: GraphSkeletonEdge[];
};

export type GraphViewSnapshot = GraphView & {
  nodes: GraphNode[];
  edges: GraphEdge[];
};

export type GraphLintFinding = {
  severity: "info" | "warning" | "error";
  code: string;
  message: string;
  entityId?: string;
  entityTable?: string;
  count?: number;
};

/**
 * The reconciliation verdicts worth keeping past the job row that produced
 * them: a judged duplicate and a judged contradiction. `supersedes` is not
 * here because it is already resolved — it becomes an edge, and recall reads
 * it. These two are the ones that need a person, so they need somewhere to wait.
 */
export type ReconcileFlagCode = "possible_duplicate" | "contradiction_candidate";

export type ReconcileFlag = {
  code: ReconcileFlagCode;
  /** The candidate the flagged node was judged against. */
  otherNodeId: string;
  /** The judge's reason, as written into the job result. */
  detail: string;
};

export type GraphLintReport = {
  generatedAt: string;
  summary: {
    nodes: number;
    edges: number;
    findings: number;
    errors: number;
    warnings: number;
  };
  findings: GraphLintFinding[];
};

/**
 * The note an atom points at. Lean by default — id, type, slug, title,
 * revision and date — because the packed body is already in `context`; with
 * `bodies: true` it is the whole node with `content` set to the packed slice.
 */
export type RecallNode = Pick<GraphNode, "id" | "type" | "slug" | "title" | "revisionId" | "updatedAt"> & Partial<GraphNode>;

/** An evidence span the pack quoted. Lean by default (its text is in `context`); full with `bodies: true`. */
export type RecallEvidence = Pick<TextUnit, "id" | "sourceId" | "ordinal" | "sectionPath"> & Partial<TextUnit>;

export type RecallAtom = {
  node: RecallNode;
  /** Whether this atom is backed by a resolvable text-unit citation or is explicitly inference. */
  provenance: "citation" | "agent_inference";
  score: number;
  hops: number;
  tokens: number;
  /** True when atom.node.content is a packed slice of the note body, not the full body. */
  contentTruncated: boolean;
  /** Which space the note lives in, reported only while a team is active. */
  space?: "mine" | "team";
};

export type RecallCitation = {
  nodeId: string | null;
  sourceId: string | null;
  textUnitId: string | null;
};

/**
 * What recall understood the question to be asking about in time, when it
 * understood anything at all. Additive and optional: absent from every pack
 * whose query carried no temporal words, which is every pack today. It exists
 * so an agent can say "as of January" instead of silently answering about a
 * different time.
 */
export type RecallTemporalScope = TemporalScope & {
  /** Always "reweight": a parsed scope moves ranking, it never removes candidates. */
  applied: "reweight";
  /** The text the lexical and semantic arms actually searched for, minus the date phrase. */
  searchQuery: string;
};

export type RecallResult = {
  context: string;
  atoms: RecallAtom[];
  edges: GraphEdge[];
  evidence: RecallEvidence[];
  citations: RecallCitation[];
  tokenBudget: number;
  /** The whole serialized response (compact JSON), estimated as chars/4. Never above tokenBudget. */
  spentTokens: number;
  /** The `context` text alone, estimated as chars/4. */
  contextTokens: number;
  /** True when a candidate, an evidence span, or part of a packed body did not fit. */
  truncated: boolean;
  /**
   * True when no direct hit holds a quarter of the question's distinctive
   * terms and nothing is semantically close: the graph probably does not hold
   * an answer, and the atoms are leads, not answers. The context says so too.
   */
  weakMatch: boolean;
  temporalScope?: RecallTemporalScope;
  /** Immutable receipt ID stamped by Wave 2 recall receipt hooks (when enabled). */
  receiptId?: string;
  /** Deep-link to 1-click causal replay in the graph view (`/graph?receipt=<id>`). */
  replayUrl?: string;
  /** Inline source/file provenance summaries keyed by sourceId. */
  sources?: Record<string, SourceSummary>;
};

/**
 * A recall told as it happens.
 *
 * `performRecall` normally speaks once, at the end, and a pack tells you what
 * retrieval concluded but not what it did. The trace is the same run narrated:
 * every event is emitted from the line that does the work, carrying the rows
 * that line actually produced, at the moment it produced them. Nothing here is
 * derived after the fact and nothing is replayed — the graph-chat view lights
 * up exactly the nodes recall touched, in the order recall touched them, and
 * that honesty is the whole reason the hook exists rather than a timeline
 * reconstructed from the result.
 *
 * Costs nothing when unused: with no `onTrace` the emitter is never called and
 * no arrays are built.
 */
export type RecallTraceEvent =
  /** One arm of hybrid search settled. Emitted per arm that ran, as it ran. */
  | { stage: "seeds"; arm: SearchArm; nodes: SearchResultNode[] }
  /** The fused (RRF) seed pool the rest of recall works from. */
  | { stage: "fused"; nodes: SearchResultNode[] }
  /** One seed's neighborhood came back; `nodes` are the candidates it ADDED. */
  | { stage: "expanded"; seedNodeId: string; nodes: Array<{ node: GraphNode; hops: number }> }
  /** The final candidate order, after reranking/MMR/temporal reweight. */
  | { stage: "ranked"; reranked: boolean; nodes: Array<{ node: GraphNode; score: number; hops: number }> };

export type RecallTrace = (event: RecallTraceEvent) => void;

export type RecallCallOptions = {
  onTrace?: RecallTrace;
  utilityCounts?: Map<string, { helped: number; misled: number }> | null;
  loadUtilityCounts?: (
    nodeIds: string[],
  ) => MaybePromise<Map<string, { helped: number; misled: number }> | null | undefined>;
};

export type ProjectResult =
  | { format: "markdown"; content: string }
  | { format: "mind_map"; nodes: GraphNode[]; edges: GraphEdge[] }
  | { format: "agent_context"; context: string; evidence: TextUnit[] };

/** Notes moved between a member's private space and the team space. */
export type SpaceMoveResult = {
  moved: Array<{ id: string; slug: string; title: string }>;
  skipped: Array<{ ref: string; reason: string }>;
  keptPrivate?: Array<{ id: string; slug: string; title: string }>;
};

export type SimilarNote = { nodeId: string; slug: string; title: string; score: number; space: "mine" | "team"; match: "title" | "meaning" };

export type ShareableResult = {
  total: number;
  notes: Array<{ id: string; slug: string; title: string; summary: string | null; updatedAt: string; looksLikeCredential: boolean; closestTeamNote?: { slug: string; title: string; distance: number } }>;
};

export type TopicBriefCacheEntry = {
  ownerId: string;
  nodeId: string;
  slug: string;
  sourceFingerprint: string;
  markdown: string;
  compiledAt: string;
};

export type CleanupNoteCategory = "superseded" | "duplicate" | "unused";

export type CleanupNoteCandidate = {
  nodeId: string;
  slug: string;
  title: string;
  category: CleanupNoteCategory;
  reason: string;
  updatedAt: string;
  accessCount: number;
};

export type CleanupSourceCandidate = {
  sourceId: string;
  title: string;
  bytes: number;
  createdAt: string;
  citedByCount: number;
};

export type CleanupCandidatesResult = {
  notes: CleanupNoteCandidate[];
  sources: CleanupSourceCandidate[];
  totals: {
    liveNotes: number;
    importedBytes: number;
  };
};

export type DeleteSourcesResult = {
  deleted: number;
  freedBytes: number;
};

/** What `upsertSource` did: added a new source, replaced the one under the id, or found it unchanged. */
export type UpsertSourceOutcome = "created" | "replaced" | "unchanged";

export type UpsertSourceResult = {
  source: GraphSource;
  textUnits: TextUnit[];
  externalId: string;
  outcome: UpsertSourceOutcome;
};

export type GraphStore = {
  /** Optional persistent cache for compiled Living Topic Briefs (Postgres 042_living_memory.sql). */
  readTopicBriefCache?(input: { ownerId: string; nodeId: string }): MaybePromise<TopicBriefCacheEntry | null>;
  writeTopicBriefCache?(entry: TopicBriefCacheEntry): MaybePromise<void>;
  /** Teams live in Postgres only; the memory store leaves these out. */
  shareable?(input: ShareableInput, context?: GraphOperationContext): Promise<ShareableResult>;
  similarAcrossSpaces?(input: { title: string; summary: string }, limit: number, context?: GraphOperationContext): Promise<SimilarNote[]>;
  teamNoteIds?(nodeIds: string[], context?: GraphOperationContext): Promise<Set<string>>;
  share?(input: ShareInput, context?: GraphOperationContext): Promise<SpaceMoveResult>;
  unshare?(input: ShareInput, context?: GraphOperationContext): Promise<SpaceMoveResult>;
  ingest(input: IngestInput, context?: GraphOperationContext): MaybePromise<{ source: GraphSource; textUnits: TextUnit[] }>;
  sources(input?: { limit?: number }, context?: GraphOperationContext): MaybePromise<GraphSourceOverview[]>;
  readSource(input: { sourceId: string }, context?: GraphOperationContext): MaybePromise<GraphSourceDocument | null>;
  /** Every source the caller may read, oldest first, a page at a time; `sources` lists only the caller's own, so a read-only key sees none there. */
  listSources(input: ListSourcesQuery, context?: GraphOperationContext): MaybePromise<ListSourcesResult>;
  /** Batch-load source provenance summaries by source ID (deduped, owner-scoped). */
  readSourcesByIds(ids: string[], context?: GraphOperationContext): Promise<Record<string, SourceSummary>>;
  readDocument(input: { uri: string }, context?: GraphOperationContext): MaybePromise<GraphDocument | null>;
  /** `observer` is optional instrumentation only; it cannot change the result. */
  search(input: SearchInput, context?: GraphOperationContext, observer?: SearchObserver): MaybePromise<SearchResult>;
  grep(input: GrepInput, context?: GraphOperationContext): MaybePromise<GrepResult>;
  /**
   * Read a node with its evidence and annotations. By default bumps access
   * activation (accessCount/lastAccessedAt); pass `{ trackAccess: false }` for
   * internal reads (dedupe, recall packing) that must not perturb activation.
   */
  read(input: ReadInput, context?: GraphOperationContext, opts?: { trackAccess?: boolean }): MaybePromise<ReadResult | null>;
  neighborhood(input: NeighborhoodInput, context?: GraphOperationContext): MaybePromise<NeighborhoodResult>;
  /**
   * Soft-delete nodes (set deleted_at), expire their incident edges, prune
   * revision embeddings, and emit events. Idempotent and owner-scoped.
   */
  tombstoneNodes(ids: string[], context?: GraphOperationContext): MaybePromise<{ tombstoned: string[] }>;
  /**
   * Undo tombstoneNodes: clear deleted_at and add back, as new edge versions,
   * each incident link whose latest version a tombstone expired and whose far
   * end is live. Embeddings are re-queued. Idempotent and owner-scoped.
   */
  restoreNodes(ids: string[], context?: GraphOperationContext): MaybePromise<{ restored: string[]; edgeIds: string[] }>;
  /** The live note that superseded the retired note with this slug, if any: where a merged-away slug now lives. */
  successorOfRetired?(slug: string, context?: GraphOperationContext): MaybePromise<string | null>;
  /** Whether an owner id is a person's private space, a team's shared space, or an isolated graph space; null when unknown. */
  spaceKind?(ownerId: string): Promise<"private" | "shared" | "graph" | null>;
  /**
   * Trigram/Jaccard title similarity over ACTIVE nodes. Scores are > 0.25;
   * an exact normalized-title match scores 1.0.
   */
  findSimilarTitles(title: string, limit: number, context?: GraphOperationContext): MaybePromise<Array<{ node: GraphNode; score: number }>>;
  /**
   * Batched evidence fetch for many nodes in one query. When `query` is given,
   * units are ranked by full-text relevance to it; at most `perNodeLimit`
   * (default 5) units per node.
   */
  getEvidenceForNodes(nodeIds: string[], context?: GraphOperationContext, opts?: { query?: string; perNodeLimit?: number }): MaybePromise<Map<string, TextUnit[]>>;
  /**
   * Return node ids with at least one attached evidence annotation, including
   * source-level annotations that have no text unit to pack.
   */
  evidenceNodeIds(nodeIds: string[], context?: GraphOperationContext): MaybePromise<Set<string>>;
  /**
   * Batched lookup of distinct visible source IDs linked to each node via
   * annotations (both direct `annotation.sourceId` and indirect
   * `annotation.textUnitId -> textUnit.sourceId`).
   */
  evidenceSourceIdsForNodes?(nodeIds: string[], context?: GraphOperationContext): MaybePromise<Map<string, string[]>>;
  /**
   * Resolve quoted span text to the text unit(s) containing it (backlog #9a —
   * cite by quote). Exact matches contain the quote verbatim
   * (case-insensitive); fuzzy matches come back only when nothing contains it,
   * scored by containment of the quote's content terms. Owner-scoped, so an
   * agent can never resolve a quote against another tenant's text.
   */
  resolveTextQuote(input: { quote: string; sourceId?: string; textUnitId?: string; limit?: number }, context?: GraphOperationContext): MaybePromise<TextQuoteMatch[]>;
  /**
   * Return one text unit's text when it resolves in the caller's owner scope.
   * Raw-UUID evidence uses this fail-closed lookup before attaching so it can
   * apply the same support score as the weak-evidence lint.
   */
  textUnitText(input: { textUnitId: string }, context?: GraphOperationContext): MaybePromise<string | null>;
  /**
   * Record units as served to this session. Internal plumbing — drivers call
   * it from their own read paths (ingest/search/grep/read/project), and
   * performRecall calls it for the evidence that actually made the pack.
   */
  markTextUnitsServed(textUnitIds: string[], context?: GraphOperationContext): MaybePromise<void>;
  /**
   * Was this unit served to the current session (backlog #9b)? `remember`
   * flags cited units that were not — a ref the agent never received is a
   * hallucination by definition. Heuristic (in-process, per-owner, capped):
   * backs a warning, never a rejection.
   */
  textUnitWasServed(input: { textUnitId: string }, context?: GraphOperationContext): MaybePromise<boolean>;
  /**
   * Active `supersedes` edges pointing AT the given nodes — i.e. which of them
   * a newer node has replaced. Recall uses it to mark superseded atoms so an
   * agent prefers the successor instead of reading two co-equal "truths".
   */
  supersededBy(nodeIds: string[], context?: GraphOperationContext): MaybePromise<Map<string, { byNodeId: string; byTitle: string }>>;
  recall(input: RecallInput, context?: GraphOperationContext, options?: RecallCallOptions): MaybePromise<RecallResult>;
  link(input: LinkInput, context?: GraphOperationContext): MaybePromise<GraphEdge | null>;
  invalidateEdge(input: InvalidateEdgeInput, context?: GraphOperationContext): MaybePromise<GraphEdge | null>;
  capture(input: CaptureInput, context?: GraphOperationContext): MaybePromise<GraphNode>;
  annotate(input: AnnotateInput, context?: GraphOperationContext): MaybePromise<GraphAnnotation>;
  update(input: UpdateInput, context?: GraphOperationContext): MaybePromise<GraphNode | { conflict: true; currentRevisionId: string } | null>;
  project(input: ProjectInput, context?: GraphOperationContext): MaybePromise<ProjectResult | null>;
  timeline(context?: GraphOperationContext): MaybePromise<GraphEvent[]>;
  events(input?: EventFeedInput, context?: GraphOperationContext): MaybePromise<GraphEventFeed>;
  eventStats(context?: GraphOperationContext): MaybePromise<GraphEventStats>;
  /** Aggregated contributor/agent activity leaderboard (single SQL rollup in Postgres). */
  leaderboard(context?: GraphOperationContext, options?: LeaderboardOptions): MaybePromise<LeaderboardEntry[]>;
  /** UTC day buckets of first-written memories, ascending; empty days absent. */
  memoryDays(context?: GraphOperationContext): MaybePromise<MemoryDay[]>;
  /** Live nodes with their type and first-write timestamp, ascending by createdAt. */
  memoryTimestamps(context?: GraphOperationContext): MaybePromise<MemoryTimestamp[]>;
  lint(context?: GraphOperationContext): MaybePromise<GraphLintReport>;
  /**
   * Settle any buffered activation bumps. Reads strengthen a node's activation
   * through a timed buffer (src/activation.ts), so a count read straight off
   * the row can trail by a window. Production tolerates that -- activation is a
   * weak tie-breaker -- but a caller that must observe a settled count (a
   * ranking assertion, a shutdown) calls this first.
   */
  flushActivation(): MaybePromise<void>;
  /**
   * REPLACE one node's durable reconcile flags with the set a reconcile pass
   * just produced (an empty list clears them). Internal plumbing —
   * performReconcileNode is the only caller, and `lint` is the only reader.
   * Replace, not append: the latest pass is the whole truth about that node,
   * so a re-judged node that is no longer a duplicate loses the flag.
   */
  recordReconcileFlags(
    input: { nodeId: string; flags: ReconcileFlag[] },
    context?: GraphOperationContext,
  ): MaybePromise<void>;
  createView(input: CreateViewInput, context?: GraphOperationContext): MaybePromise<GraphViewSnapshot>;
  views(input?: ListViewsInput, context?: GraphOperationContext): MaybePromise<GraphView[]>;
  readView(input: ReadViewInput, context?: GraphOperationContext): MaybePromise<GraphViewSnapshot | null>;
  deleteView(input: DeleteViewInput, context?: GraphOperationContext): MaybePromise<{ deleted: boolean; view: GraphView | null }>;
  exportMarkdown(context?: GraphOperationContext): MaybePromise<Record<string, string>>;
  exportGraph(context?: GraphOperationContext, options?: { includeContent?: boolean; includeViews?: boolean }): MaybePromise<GraphSnapshot>;
  graphSkeleton(context?: GraphOperationContext, options?: GraphSkeletonOptions): MaybePromise<GraphSkeletonResult>;
  searchGraphStubs(context?: GraphOperationContext, options?: SearchGraphStubsOptions): MaybePromise<GraphSkeletonNode[]>;
  expandGraph(context?: GraphOperationContext, options?: ExpandGraphOptions): MaybePromise<ExpandGraphResult>;
  enqueueJob(input: EnqueueJobInput, context?: GraphOperationContext): MaybePromise<GraphJob>;
  jobs(input?: ListJobsInput, context?: GraphOperationContext): MaybePromise<GraphJob[]>;
  runJob(input?: RunJobInput, context?: GraphOperationContext): MaybePromise<GraphJob | null>;
  /** Safe personal-space cleanup discovery: superseded, duplicate, unused notes and largest sources. */
  cleanupCandidates(context?: GraphOperationContext): MaybePromise<CleanupCandidatesResult>;
  /** Hard-delete imported sources (and their chunks, units, and annotations) in the caller's personal space. */
  deleteSources(sourceIds: string[], context?: GraphOperationContext): MaybePromise<DeleteSourcesResult>;
  /**
   * Create or replace the caller's source under its own id. Same kind and text:
   * only title, uri and metadata change. Other text: the old source and its
   * units go and the new one takes the id, in one step. Never merges with
   * another source that has the same text.
   */
  upsertSource(externalId: string, input: IngestInput, context?: GraphOperationContext): MaybePromise<UpsertSourceResult>;
  /** Hard-delete the caller's source under its own id. Deleting an id that holds nothing is not an error. */
  deleteSourceByExternalId(externalId: string, context?: GraphOperationContext): MaybePromise<{ deleted: boolean }>;
  /**
   * Transactionally hard-delete every graph row, embedding, policy, receipt,
   * skill, task, and job belonging to `spaceId` before deleting or wiping a
   * space, preventing ON DELETE SET NULL leaks. Returns any R2/blob
   * `storageUris` that callers should remove from object storage.
   */
  purgeSpace(spaceId: string): Promise<{ storageUris: string[] }>;
  health(): MaybePromise<{ ok: true }>;
};

export function isTextUnit(value: TextUnit | GraphSource): value is TextUnit {
  return "sourceId" in value && "text" in value;
}

export function sha256(input: string): string {
  return createHash("sha256").update(input).digest("hex");
}

export const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** Internal node metadata keys owned by sharing/privacy flows; callers cannot overwrite or spoof them. */
export const RESERVED_NODE_METADATA_KEYS = ["keptPrivateAt", "sharedFrom", "sharedAt"] as const;

const RESERVED_NODE_METADATA_KEY_SET: ReadonlySet<string> = new Set(RESERVED_NODE_METADATA_KEYS);

/**
 * Merge caller-supplied node metadata onto existing node metadata while
 * preserving reserved internal keys (`keptPrivateAt`, `sharedFrom`, `sharedAt`)
 * and any untouched existing keys (such as workspace-policy `kind` unless
 * explicitly provided by the caller).
 */
export function mergeCallerNodeMetadata(
  existing: Record<string, unknown> | undefined,
  incoming: Record<string, unknown> | undefined,
): Record<string, unknown> {
  const merged: Record<string, unknown> = existing ? { ...existing } : {};
  if (!incoming) return merged;
  for (const [key, value] of Object.entries(incoming)) {
    if (
      RESERVED_NODE_METADATA_KEY_SET.has(key) ||
      key === "__proto__" ||
      key === "constructor" ||
      key === "prototype" ||
      value === undefined
    ) {
      continue;
    }
    merged[key] = value;
  }
  return merged;
}

function isPlainMetadataObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function jsonbContainsValue(actual: unknown, expected: unknown): boolean {
  if (expected === null || typeof expected !== "object") {
    return actual === expected;
  }
  if (Array.isArray(expected)) {
    if (!Array.isArray(actual)) return false;
    return expected.every((expectedItem) =>
      actual.some((actualItem) => jsonbContainsValue(actualItem, expectedItem)),
    );
  }
  if (!isPlainMetadataObject(actual)) return false;
  for (const [key, expectedVal] of Object.entries(expected as Record<string, unknown>)) {
    if (expectedVal === undefined) continue;
    if (!Object.prototype.hasOwnProperty.call(actual, key)) return false;
    if (!jsonbContainsValue(actual[key], expectedVal)) return false;
  }
  return true;
}

/**
 * A filter as plain containment alternatives: the metadata matches when it
 * contains any one of them. `{ k: { anyOf: [a, b] } }` becomes `{ k: a }`,
 * `{ k: [a] }`, `{ k: b }`, `{ k: [b] }`, so a scalar value and an array holding
 * the value both match. Null when the filter matches everything.
 */
export function metadataFilterAlternatives(
  filter: Record<string, unknown> | undefined,
): Array<Record<string, unknown>> | null {
  if (!filter) return null;
  const entries = Object.entries(filter).filter(([, value]) => value !== undefined);
  if (entries.length === 0) return null;
  let alternatives: Array<Record<string, unknown>> = [{}];
  for (const [key, value] of entries) {
    const options = isAnyOfOperator(value) ? value.anyOf.flatMap((item) => [item, [item]]) : [value];
    alternatives = alternatives.flatMap((alt) => options.map((option) => ({ ...alt, [key]: option })));
  }
  return alternatives;
}

/**
 * Postgres JSONB `@>` containment semantics in TypeScript, plus `anyOf`:
 * - Empty or undefined filter matches everything (`true`).
 * - Missing metadata does not match a non-empty filter (`false`).
 * - Every own key in `filter` must exist as an own key on `metadata` whose value
 *   contains the expected value (recursive for plain objects; array containment
 *   requires every expected element to be contained by at least one actual
 *   element; strict `===` for primitives and `null`).
 * - `{ key: { anyOf: [...] } }` matches when the value equals, or the array
 *   holds, any listed item (see `metadataFilterAlternatives`).
 */
export function matchesMetadataFilter(
  metadata: Record<string, unknown> | undefined,
  filter: Record<string, unknown> | undefined,
): boolean {
  const alternatives = metadataFilterAlternatives(filter);
  if (!alternatives) return true;
  if (!metadata || !isPlainMetadataObject(metadata)) return false;
  return alternatives.some((alternative) =>
    Object.entries(alternative).every(
      ([key, expected]) =>
        Object.prototype.hasOwnProperty.call(metadata, key) && jsonbContainsValue(metadata[key], expected),
    ),
  );
}

export type LightweightVitalityNode = {
  id: string;
  type: GraphNode["type"];
  slug: string;
  title: string;
  updatedAt: string;
  accessCount: number;
  lastAccessedAt: string | null;
};

export type LightweightSupersession = {
  recordedAt: string;
  fromTitle: string;
};

/**
 * Lightweight vitality classification without running store.lint() or joining
 * node_revision / text_unit. Uses ACT-R recency/access, exact global degree,
 * durable reconcile_flag codes, and active `supersedes` edges scoped to the
 * returned node set.
 */
export function classifySkeletonNodeVitality(input: {
  node: LightweightVitalityNode;
  degree: number;
  reconcileFlagCodes?: ReadonlyArray<ReconcileFlagCode> | undefined;
  supersessions?: ReadonlyArray<LightweightSupersession> | undefined;
  nowMs?: number | undefined;
}): VitalityState {
  const { node, degree, reconcileFlagCodes, supersessions } = input;
  if (node.type === "view") return "steady";
  const nowMs = input.nowMs ?? Date.now();
  const targetMs = Date.parse(node.updatedAt);

  let supersededByTitle: string | null = null;
  let revivedSupersession = false;
  if (supersessions && supersessions.length > 0) {
    for (const sup of supersessions) {
      const edgeMs = Date.parse(sup.recordedAt);
      if (Number.isFinite(edgeMs) && Number.isFinite(targetMs)) {
        if (edgeMs >= targetMs) {
          supersededByTitle = sup.fromTitle;
          break;
        }
        revivedSupersession = true;
      } else {
        supersededByTitle = sup.fromTitle;
        break;
      }
    }
  }

  const findings: GraphLintFinding[] = [];
  if (reconcileFlagCodes) {
    for (const code of reconcileFlagCodes) {
      if (code === "contradiction_candidate") {
        findings.push({ severity: "warning", code: "reconcile_contradiction", message: "" });
      } else if (code === "possible_duplicate") {
        findings.push({ severity: "warning", code: "reconcile_duplicate", message: "" });
      }
    }
  }
  if (degree === 0) {
    findings.push({ severity: "info", code: "orphan_node", message: "" });
  }

  const fullStub: GraphNode = {
    id: node.id,
    type: node.type,
    slug: node.slug,
    title: node.title,
    summary: null,
    content: null,
    revisionId: node.id,
    updatedAt: node.updatedAt,
    accessCount: node.accessCount,
    lastAccessedAt: node.lastAccessedAt,
  };

  return classifyNodeVitality({
    node: fullStub,
    degree,
    findings,
    supersededByTitle,
    revivedSupersession,
    nowMs,
  }).state;
}

export type SkeletonCandidateNode = {
  id: string;
  degree: number;
  accessCount: number;
  updatedAt: string;
  isReview: boolean;
};

export type SkeletonCandidateEdge = {
  fromNodeId: string;
  toNodeId: string;
  weight: number;
};

function compareHubRank(a: SkeletonCandidateNode, b: SkeletonCandidateNode): number {
  return (
    b.degree - a.degree ||
    b.accessCount - a.accessCount ||
    b.updatedAt.localeCompare(a.updatedAt) ||
    a.id.localeCompare(b.id)
  );
}

function compareRecencyRank(a: SkeletonCandidateNode, b: SkeletonCandidateNode): number {
  return (
    b.updatedAt.localeCompare(a.updatedAt) ||
    b.accessCount - a.accessCount ||
    a.id.localeCompare(b.id)
  );
}

/**
 * Deterministic high-signal node selection for capped graph skeletons:
 * 1. Focus node + its 1-hop & 2-hop neighborhood (up to ~60 nodes).
 * 2. Top hubs by (degree, accessCount, updatedAt) + their strongest 1-hop neighbors.
 * 3. Small representative sample (up to ~12) of recent & review orphans.
 */
export function selectSkeletonNodeIds(input: {
  nodes: SkeletonCandidateNode[];
  edges: SkeletonCandidateEdge[];
  limit: number;
  focusId?: string | null;
  totalNodes?: number;
}): string[] {
  const { nodes, edges, focusId } = input;
  const limit = Math.max(1, Math.trunc(input.limit));
  const totalNodes = input.totalNodes ?? nodes.length;
  if (nodes.length <= limit && totalNodes <= limit) {
    return nodes.map((node) => node.id);
  }

  const nodeById = new Map(nodes.map((node) => [node.id, node]));
  const adj = new Map<string, Array<{ to: string; weight: number }>>();
  for (const edge of edges) {
    if (edge.fromNodeId === edge.toNodeId) continue;
    if (!nodeById.has(edge.fromNodeId) || !nodeById.has(edge.toNodeId)) continue;
    let fromList = adj.get(edge.fromNodeId);
    if (!fromList) {
      fromList = [];
      adj.set(edge.fromNodeId, fromList);
    }
    fromList.push({ to: edge.toNodeId, weight: edge.weight });
    let toList = adj.get(edge.toNodeId);
    if (!toList) {
      toList = [];
      adj.set(edge.toNodeId, toList);
    }
    toList.push({ to: edge.fromNodeId, weight: edge.weight });
  }

  const selected = new Set<string>();

  // 1. Focus + 1-hop & 2-hop neighborhood (up to 60 nodes)
  if (focusId && nodeById.has(focusId)) {
    const focusCap = Math.min(limit, 60);
    selected.add(focusId);

    const hop1Best = new Map<string, number>();
    for (const edge of adj.get(focusId) ?? []) {
      const prev = hop1Best.get(edge.to);
      if (prev === undefined || edge.weight > prev) hop1Best.set(edge.to, edge.weight);
    }
    const hop1Sorted = [...hop1Best.entries()]
      .map(([id, weight]) => ({ node: nodeById.get(id)!, weight }))
      .sort((a, b) => b.weight - a.weight || compareHubRank(a.node, b.node));

    const hop1Added: string[] = [];
    for (const entry of hop1Sorted) {
      if (selected.size >= focusCap) break;
      if (!selected.has(entry.node.id)) {
        selected.add(entry.node.id);
        hop1Added.push(entry.node.id);
      }
    }

    if (selected.size < focusCap && hop1Added.length > 0) {
      const hop2Best = new Map<string, number>();
      for (const h1 of hop1Added) {
        for (const edge of adj.get(h1) ?? []) {
          if (selected.has(edge.to)) continue;
          const prev = hop2Best.get(edge.to);
          if (prev === undefined || edge.weight > prev) hop2Best.set(edge.to, edge.weight);
        }
      }
      const hop2Sorted = [...hop2Best.entries()]
        .map(([id, weight]) => ({ node: nodeById.get(id)!, weight }))
        .sort((a, b) => b.weight - a.weight || compareHubRank(a.node, b.node));
      for (const entry of hop2Sorted) {
        if (selected.size >= focusCap) break;
        selected.add(entry.node.id);
      }
    }
  }

  // 2. Partition remaining budget between hubs+neighbors and a small orphan sample
  const remaining = limit - selected.size;
  if (remaining <= 0) return [...selected];

  const unselectedOrphans = nodes.filter((node) => node.degree === 0 && !selected.has(node.id));
  const orphanQuota =
    unselectedOrphans.length > 0 && remaining >= 8
      ? Math.min(12, Math.max(1, Math.floor(remaining * 0.1)), unselectedOrphans.length)
      : 0;
  const connectedTarget = limit - orphanQuota;

  const connected = nodes
    .filter((node) => node.degree > 0 && !selected.has(node.id))
    .sort(compareHubRank);

  const NEIGHBORS_PER_HUB = 6;
  for (const hub of connected) {
    if (selected.size >= connectedTarget) break;
    if (!selected.has(hub.id)) selected.add(hub.id);
    if (selected.size >= connectedTarget) break;

    const nbrBest = new Map<string, number>();
    for (const edge of adj.get(hub.id) ?? []) {
      if (selected.has(edge.to)) continue;
      const prev = nbrBest.get(edge.to);
      if (prev === undefined || edge.weight > prev) nbrBest.set(edge.to, edge.weight);
    }
    const topNeighbors = [...nbrBest.entries()]
      .map(([id, weight]) => ({ node: nodeById.get(id)!, weight }))
      .sort((a, b) => b.weight - a.weight || compareHubRank(a.node, b.node))
      .slice(0, NEIGHBORS_PER_HUB);
    for (const entry of topNeighbors) {
      if (selected.size >= connectedTarget) break;
      selected.add(entry.node.id);
    }
  }

  for (const node of connected) {
    if (selected.size >= connectedTarget) break;
    selected.add(node.id);
  }

  // 3. Representative sample of recent & review orphans
  if (selected.size < limit && unselectedOrphans.length > 0) {
    const orphanSlots = limit - selected.size;
    const reviewOrphans = unselectedOrphans.filter((node) => node.isReview).sort(compareRecencyRank);
    const freshOrphans = unselectedOrphans.filter((node) => !node.isReview).sort(compareRecencyRank);
    const reviewTarget = Math.min(reviewOrphans.length, Math.ceil(orphanSlots / 2));

    for (let i = 0; i < reviewTarget && selected.size < limit; i += 1) {
      selected.add(reviewOrphans[i]!.id);
    }
    for (const orphan of freshOrphans) {
      if (selected.size >= limit) break;
      selected.add(orphan.id);
    }
    for (let i = reviewTarget; i < reviewOrphans.length && selected.size < limit; i += 1) {
      selected.add(reviewOrphans[i]!.id);
    }
  }

  // 4. Final fallback fill if anything remains under limit
  if (selected.size < limit) {
    for (const node of [...nodes].sort(compareHubRank)) {
      if (selected.size >= limit) break;
      selected.add(node.id);
    }
  }

  return [...selected];
}
