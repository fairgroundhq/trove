/**
 * In-memory graph store — the TEST DOUBLE driver (backlog #6, decision
 * recorded 2026-07-19).
 *
 * Postgres is the product; this driver exists so the test suite runs without
 * a database. The GraphStore interface is the contract and behavioral tests
 * run against both drivers, but retrieval semantics are only APPROXIMATED:
 *
 * - Lexical matching uses tokenized, lightly singularized vocabularies
 *   (queryNormalize's tokenizeForMatch), not pg's english-dictionary
 *   `to_tsvector` stemming. "weddings" finds "wedding" and "all" no longer
 *   finds "call" — the two divergences that bit — but deeper morphology
 *   ("ran"/"run") and ts_rank_cd scoring are intentionally not reproduced.
 * - Semantic search dual-embeds raw + normalized and takes the min distance,
 *   like the pg driver; vectors come from the deterministic fake provider
 *   unless a real one is configured.
 * - Owner enforcement is limited to security-sensitive parity seams such as
 *   raw evidence lookup; no real embedding backfill, heuristic-only
 *   reconciliation judge by default (tests must not make network calls).
 *
 * When a behavior matters, assert it against Postgres too — a green run on
 * this driver alone says the logic works, not that the SQL does.
 */

import { randomUUID } from "node:crypto";
import {
  contentTerms,
  normalizeMatchToken,
  normalizeRetrievalQuery,
  retrievalQueryTerms,
  namedTitlePhrases,
  queryNamesTitle,
  tokenizeForMatch,
} from "./queryNormalize.js";
import type {
  AnnotateInput,
  CaptureInput,
  CreateViewInput,
  DeleteViewInput,
  EnqueueJobInput,
  EventFeedInput,
  GraphAnnotation,
  GraphEdge,
  GraphNode,
  GraphSource,
  GraphView,
  GrepInput,
  IngestInput,
  InvalidateEdgeInput,
  LinkInput,
  ListJobsInput,
  ListViewsInput,
  NeighborhoodInput,
  ProjectInput,
  ReadViewInput,
  ReadInput,
  RecallInput,
  RunJobInput,
  SearchInput,
  TextUnit,
  UpdateInput,
} from "./contracts.js";
import {
  compileGrepPattern,
  GIANT_CONTENT_CHARS,
  grepExcerpt,
  maxSemanticDistanceFor,
  reciprocalRankFusion,
  reportSearchArm,
} from "./retrievalPolicy.js";
import {
  classifySkeletonNodeVitality,
  isTextUnit,
  matchesMetadataFilter,
  mergeCallerNodeMetadata,
  selectSkeletonNodeIds,
  type ExpandGraphOptions,
  type ExpandGraphResult,
  type GraphSkeletonEdge,
  type GraphSkeletonNode,
  type GraphSkeletonOptions,
  type GraphSkeletonResult,
  type GraphTotals,
  type LightweightSupersession,
  type SearchGraphStubsOptions,
  type SearchObserver,
  sha256,
  type CleanupCandidatesResult,
  type DeleteSourcesResult,
  type ListSourcesQuery,
  type ListSourcesResult,
  encodeSourceCursor,
  type UpsertSourceResult,
  type GraphEvent,
  type GraphEventFeed,
  type GraphEventStats,
  type MemoryDay,
  type MemoryTimestamp,
  type ReconcileFlag,
  type ReconcileFlagCode,
  type GraphJob,
  type GraphOperationContext,
  type GraphLintReport,
  type GraphSnapshot,
  type GraphStore,
  type GraphViewSnapshot,
  type GrepMatch,
  type GrepResult,
  type NeighborhoodNode,
  type NeighborhoodResult,
  type ProjectResult,
  type ReadResult,
  type RecallCallOptions,
  type RecallResult,
  type SearchResult,
  type SourceSummary,
  type TextQuoteMatch,
} from "./graphCore.js";
import {
  CLEANUP_MAX_NOTES,
  CLEANUP_MAX_SOURCES,
  assembleCleanupNoteCandidates,
  type RawDuplicateNote,
  type RawSupersededNote,
  type RawUnusedNote,
} from "./cleanup.js";
import { performRecall } from "./recall.js";
import {
  formatAgentName,
  formatMemberName,
  LEADERBOARD_JOB_ACTIONS,
  LEADERBOARD_MEMORY_ACTIONS,
  LEADERBOARD_SYSTEM_ACTORS,
  resolveAgentKey,
  sortLeaderboard,
  type LeaderboardEntry,
  type LeaderboardOptions,
} from "./leaderboard.js";
import { renderAgentContext, renderMarkdownProjection } from "./render.js";
import { decodeEventCursor, encodeEventCursor, isSmokeEvent, WRITE_ACTIONS } from "./events.js";
import { evidenceSupportScore, FUZZY_QUOTE_CANDIDATE_FLOOR, supersessionRevivedBy } from "./evidence.js";
import {
  splitTextUnits,
  buildTextChunks,
  chunkEmbeddingInput,
  isEmbeddableUnitText,
  type TextChunk,
} from "./chunking.js";
import { ServedUnitLog } from "./servedUnits.js";
import { buildLintReport, lintNodeText } from "./lint.js";
import { cosineSimilarity, createEmbeddingProviderFromEnv, type EmbeddingProvider } from "./embeddings.js";
import type { Reranker } from "./rerank.js";
import { EdgeValidityConflictError, ownerScope, UnknownEvidenceReferenceError } from "./graphCore.js";
import {
  JOB_MAX_ATTEMPTS,
  followUpRequest,
  maintenanceRequests,
  reconcileRequest,
  runJobKind,
  TERMINAL_JOB_RETENTION_DAYS,
  type DreamModel,
  type JobHost,
  type JobRequest,
  type JobRunner,
  type StoreOptions,
} from "./jobs.js";
import { eventPruneMaxRows, eventRetentionDays } from "./events.js";
import type { ReconcileJudge } from "./reconcile.js";
import { slugify } from "./slug.js";

type Revision = {
  id: string;
  nodeId: string;
  revisionNumber: number;
  title: string | null;
  summary: string | null;
  content: string | null;
  createdAt: string;
};



export class InMemoryGraphStore implements GraphStore {
  private sourceRows = new Map<string, GraphSource & { contentText: string; metadata: Record<string, unknown> }>();
  /** Owner scope is internal metadata, mirroring owner_id columns in Postgres. */
  private sourceOwnerIds = new Map<string, string | null>();
  /** Insertion order of sources, which listSources pages by: unlike createdAt, two never tie. */
  private sourceSeq = new Map<string, number>();
  private nextSourceSeq = 0;
  /** sourceId → the caller's own id, for sources written through upsertSource. */
  private sourceExternalIds = new Map<string, string>();
  private textUnits = new Map<string, TextUnit>();
  /**
   * The chunk grain the pg driver keeps in `text_chunk` (migration 020) and
   * builds its vector index on. Held here so semantic text-unit search scores
   * the same texts on both drivers and expands a hit the same way.
   */
  private textChunks = new Map<string, TextChunk>();
  private nodes = new Map<string, GraphNode>();
  private nodeOwnerIds = new Map<string, string | null>();
  /** Per-owner slug index keyed by `${ownerId ?? ""}\0${slug}`. */
  private slugIndex = new Map<string, string>();
  private revisions = new Map<string, Revision>();
  private edges = new Map<string, GraphEdge>();
  private edgeOwnerIds = new Map<string, string | null>();
  private annotations = new Map<string, GraphAnnotation>();
  private annotationOwnerIds = new Map<string, string | null>();
  private eventLog: GraphEvent[] = [];
  private eventOwnerIds = new Map<string, string | null>();
  private graphJobs = new Map<string, GraphJob>();
  private graphViews = new Map<string, GraphView>();
  private viewOwnerIds = new Map<string, string | null>();
  /** Per-owner view slug index keyed by `${ownerId ?? ""}\0${slug}`. */
  private viewSlugIndex = new Map<string, string>();
  /** Tombstoned nodes stay in `nodes` (slugs stay taken) but every read path excludes them. */
  private deletedNodeIds = new Set<string>();
  /** Fake-provider vectors by content hash so semantic search stays cheap. */
  private embeddingCache = new Map<string, number[]>();
  /**
   * Judged reconcile verdicts by flagged node, mirroring the `reconcile_flag`
   * table. Keyed by node because a pass REPLACES that node's whole set.
   */
  private reconcileFlags = new Map<string, ReconcileFlag[]>();
  /** Session-served provenance log (backlog #9b) — same shape as the pg driver's. */
  private servedUnits = new ServedUnitLog();
  /**
   * Reconciliation judge. The in-memory driver defaults to the heuristic
   * (null) rather than the env OpenAI judge: it backs the test suite, and an
   * ambient OPENAI_API_KEY must never turn a unit test into an LLM call.
   * Inject one explicitly to test the judged path.
   */
  private reconcileJudge: ReconcileJudge | null;
  private reconcileJudgeBudget: number | undefined;
  private embeddingJobLimit: number | undefined;

  private reranker: Reranker | null;
  private embeddings: EmbeddingProvider | null;
  private dreamModel: DreamModel | null;

  private jobRunner: JobRunner;

  constructor(options: StoreOptions = {}) {
    this.jobRunner = options.jobRunner ?? runJobKind;
    this.reconcileJudge = options.reconcileJudge ?? null;
    this.reconcileJudgeBudget = options.reconcileJudgeBudget;
    this.embeddingJobLimit = options.embeddingJobLimit;
    this.reranker = options.reranker ?? null;
    this.embeddings = options.embeddings === undefined ? createEmbeddingProviderFromEnv() : options.embeddings;
    this.dreamModel = options.dreamModel ?? null;
    this.seed();
  }

  private isReadableOwner(itemOwnerId: string | null | undefined, context?: GraphOperationContext): boolean {
    const scope = ownerScope(context);
    if (!scope.scoped) return true;
    if (itemOwnerId == null) return true;
    return scope.readOwnerIds.includes(itemOwnerId);
  }

  private isWritableOwner(itemOwnerId: string | null | undefined, context?: GraphOperationContext): boolean {
    const scope = ownerScope(context);
    if (!scope.scoped) return true;
    if (itemOwnerId == null) return true;
    return itemOwnerId === scope.ownerId;
  }

  private resolveSlugEntry(
    index: Map<string, string>,
    slug: string | undefined,
    context: GraphOperationContext | undefined,
    mode: "read" | "write",
  ): string | undefined {
    if (!slug) return undefined;
    const scope = ownerScope(context);
    if (scope.scoped) {
      const owners = mode === "read" ? scope.readOwnerIds : scope.ownerId ? [scope.ownerId] : [];
      for (const owner of owners) {
        const found = index.get(ownerSlugKey(owner, slug));
        if (found) return found;
      }
      return index.get(ownerSlugKey(null, slug));
    }
    const unscoped = index.get(ownerSlugKey(null, slug));
    if (unscoped) return unscoped;
    const suffix = `\0${slug}`;
    for (const [key, id] of index) {
      if (key.endsWith(suffix)) return id;
    }
    return undefined;
  }

  ingest(input: IngestInput, context?: GraphOperationContext): { source: GraphSource; textUnits: TextUnit[] } {
    return this.insertSource(input, context, null);
  }

  upsertSource(externalId: string, input: IngestInput, context?: GraphOperationContext): UpsertSourceResult {
    const ownerId = ownerScope(context).ownerId;
    const existingId = [...this.sourceExternalIds].find(
      ([sourceId, id]) => id === externalId && (this.sourceOwnerIds.get(sourceId) ?? null) === ownerId,
    )?.[0];
    const existing = existingId ? this.sourceRows.get(existingId) : undefined;
    if (existing && existing.kind === input.kind && existing.contentSha256 === sha256(input.contentText)) {
      existing.title = input.title;
      existing.uri = input.uri ?? null;
      existing.metadata = input.metadata ?? {};
      if (input.storageUri !== undefined) existing.storageUri = input.storageUri;
      if (input.mimeType !== undefined) existing.mimeType = input.mimeType;
      if (input.byteSize !== undefined) existing.byteSize = input.byteSize;
      const { contentText: _contentText, ...publicSource } = existing;
      const textUnits = [...this.textUnits.values()]
        .filter((unit) => unit.sourceId === existing.id)
        .sort((left, right) => left.ordinal - right.ordinal);
      return { source: { ...publicSource, metadata: { ...publicSource.metadata } }, textUnits, externalId, outcome: "unchanged" };
    }
    if (existingId) this.deleteSources([existingId], context);
    const created = this.insertSource(input, context, externalId);
    return { ...created, externalId, outcome: existingId ? "replaced" : "created" };
  }

  deleteSourceByExternalId(externalId: string, context?: GraphOperationContext): { deleted: boolean } {
    const ownerId = ownerScope(context).ownerId;
    const sourceId = [...this.sourceExternalIds].find(
      ([id, external]) => external === externalId && (this.sourceOwnerIds.get(id) ?? null) === ownerId,
    )?.[0];
    if (!sourceId) return { deleted: false };
    return { deleted: this.deleteSources([sourceId], context).deleted > 0 };
  }

  private insertSource(
    input: IngestInput,
    context: GraphOperationContext | undefined,
    externalId: string | null,
  ): { source: GraphSource; textUnits: TextUnit[] } {
    const now = new Date().toISOString();
    const contentSha256 = sha256(input.contentText);
    const ownerId = ownerScope(context).ownerId;

    // Mirror Postgres upsert semantics: identical content within the same owner is
    // one source row, unless the source carries its own id (upsertSource).
    const existing = externalId === null
      ? [...this.sourceRows.values()].find(
          (row) =>
            row.kind === input.kind
            && row.contentSha256 === contentSha256
            && !this.sourceExternalIds.has(row.id)
            && (this.sourceOwnerIds.get(row.id) ?? null) === ownerId,
        )
      : undefined;
    if (existing) {
      existing.title = input.title;
      existing.metadata = input.metadata ?? existing.metadata;
      if (input.storageUri !== undefined) existing.storageUri = input.storageUri;
      if (input.mimeType !== undefined) existing.mimeType = input.mimeType;
      if (input.byteSize !== undefined) existing.byteSize = input.byteSize;
      const { contentText: _contentText, ...publicSource } = existing;
      const units = [...this.textUnits.values()]
        .filter((unit) => unit.sourceId === existing.id)
        .sort((left, right) => left.ordinal - right.ordinal);
      this.servedUnits.mark(units.map((unit) => unit.id), context);
      return { source: { ...publicSource, metadata: { ...publicSource.metadata } }, textUnits: units };
    }

    const id = randomUUID();
    const source: GraphSource & { contentText: string; metadata: Record<string, unknown> } = {
      id,
      kind: input.kind,
      title: input.title,
      uri: input.uri ?? null,
      contentSha256,
      contentText: input.contentText,
      metadata: input.metadata ?? {},
      createdAt: now,
      ...(input.storageUri !== undefined ? { storageUri: input.storageUri } : {}),
      ...(input.mimeType !== undefined ? { mimeType: input.mimeType } : {}),
      ...(input.byteSize !== undefined ? { byteSize: input.byteSize } : {}),
    };
    const units = splitTextUnits(source.id, input.contentText);

    this.sourceRows.set(source.id, source);
    this.sourceSeq.set(source.id, (this.nextSourceSeq += 1));
    this.sourceOwnerIds.set(source.id, ownerScope(context).ownerId);
    if (externalId !== null) this.sourceExternalIds.set(source.id, externalId);
    for (const unit of units) {
      this.textUnits.set(unit.id, unit);
    }
    for (const chunk of buildTextChunks(source.id, source.title, units)) {
      this.textChunks.set(chunk.id, chunk);
    }
    this.recordEvent("ingest", source.id, context, now);
    this.enqueueRequests(maintenanceRequests({ lint: true, embeddings: true }, ownerScope(context)), context);

    const { contentText: _contentText, ...publicSource } = source;
    this.servedUnits.mark(units.map((unit) => unit.id), context);
    return { source: { ...publicSource, metadata: { ...publicSource.metadata } }, textUnits: units };
  }

  sources(
    input: { limit?: number } = {},
    context?: GraphOperationContext,
  ): Array<GraphSource & { metadata: Record<string, unknown> }> {
    return [...this.sourceRows.values()]
      .filter((row) => this.isWritableOwner(this.sourceOwnerIds.get(row.id), context))
      .sort((left, right) => right.createdAt.localeCompare(left.createdAt))
      .slice(0, input.limit ?? 1000)
      .map(({ contentText: _contentText, ...row }) => row);
  }

  listSources(input: ListSourcesQuery, context?: GraphOperationContext): ListSourcesResult {
    const seq = (id: string) => this.sourceSeq.get(id) ?? 0;
    const after = input.after ? Number(input.after.at) : 0;
    const matching = [...this.sourceRows.values()]
      .filter((row) =>
        this.isReadableOwner(this.sourceOwnerIds.get(row.id), context)
        && matchesMetadataFilter(row.metadata, input.metadata)
        && seq(row.id) > after)
      .sort((left, right) => seq(left.id) - seq(right.id));
    const page = matching.slice(0, input.limit);
    const onPage = new Set(page.map((row) => row.id));
    const unitCounts = new Map<string, number>();
    for (const unit of this.textUnits.values()) {
      if (onPage.has(unit.sourceId)) unitCounts.set(unit.sourceId, (unitCounts.get(unit.sourceId) ?? 0) + 1);
    }
    const sources = page.map(({ contentText: _contentText, ...row }) => ({
      ...row,
      metadata: { ...row.metadata },
      externalId: this.sourceExternalIds.get(row.id) ?? null,
      textUnitCount: unitCounts.get(row.id) ?? 0,
    }));
    const last = page.at(-1);
    return {
      sources,
      nextCursor: last && matching.length > input.limit ? encodeSourceCursor({ at: String(seq(last.id)), id: last.id }) : null,
    };
  }

  readSource(
    input: { sourceId: string },
    context?: GraphOperationContext,
  ): (GraphSource & { metadata: Record<string, unknown>; contentText: string }) | null {
    const row = this.sourceRows.get(input.sourceId);
    if (!row) return null;
    if (!this.isReadableOwner(this.sourceOwnerIds.get(row.id), context)) return null;
    return row;
  }

  private readSourcesByIdsSync(ids: string[], context?: GraphOperationContext): Record<string, SourceSummary> {
    const uniqueIds = [...new Set(ids)];
    if (uniqueIds.length === 0) return {};
    const scope = ownerScope(context);
    const allowedOwners = scope.scoped ? new Set(scope.readOwnerIds) : null;
    const out: Record<string, SourceSummary> = {};
    for (const id of uniqueIds) {
      const row = this.sourceRows.get(id);
      if (!row) continue;
      if (allowedOwners) {
        const sourceOwner = this.sourceOwnerIds.get(id) ?? null;
        if (!sourceOwner || !allowedOwners.has(sourceOwner)) continue;
      }
      out[row.id] = {
        id: row.id,
        kind: row.kind,
        title: row.title,
        uri: row.uri,
        ...(row.mimeType !== undefined ? { mimeType: row.mimeType } : {}),
        ...(row.byteSize !== undefined ? { byteSize: row.byteSize } : {}),
        ...(row.storageUri !== undefined ? { storageUri: row.storageUri } : {}),
        metadata: { ...row.metadata },
      };
    }
    return out;
  }

  async readSourcesByIds(ids: string[], context?: GraphOperationContext): Promise<Record<string, SourceSummary>> {
    return this.readSourcesByIdsSync(ids, context);
  }

  private sourceMatchesMetadata(
    sourceId: string,
    filter: Record<string, unknown> | undefined,
    allowedOwners: Set<string> | null = null,
  ): boolean {
    const source = this.sourceRows.get(sourceId);
    if (!source) return false;
    if (allowedOwners) {
      const sourceOwner = this.sourceOwnerIds.get(sourceId) ?? null;
      if (sourceOwner !== null && !allowedOwners.has(sourceOwner)) return false;
    }
    if (!filter || Object.entries(filter).every(([, value]) => value === undefined)) return true;
    return matchesMetadataFilter(source.metadata, filter);
  }

  private nodeMatchesMetadata(
    node: GraphNode,
    filter: Record<string, unknown> | undefined,
    allowedOwners: Set<string> | null = null,
  ): boolean {
    if (!filter || Object.entries(filter).every(([, value]) => value === undefined)) return true;
    if (matchesMetadataFilter(node.metadata, filter)) return true;
    for (const annotation of this.annotations.values()) {
      if (annotation.nodeId !== node.id) continue;
      if (annotation.sourceId && this.sourceMatchesMetadata(annotation.sourceId, filter, allowedOwners)) {
        return true;
      }
      if (annotation.textUnitId) {
        const unit = this.textUnits.get(annotation.textUnitId);
        if (unit && this.sourceMatchesMetadata(unit.sourceId, filter, allowedOwners)) {
          return true;
        }
      }
    }
    return false;
  }

  readDocument(
    input: { uri: string },
    context?: GraphOperationContext,
  ): { uri: string; title: string; contentText: string; segmentCount: number } | null {
    const visibleSources = [...this.sourceRows.values()].filter((row) =>
      this.isReadableOwner(this.sourceOwnerIds.get(row.id), context),
    );
    const episodes = visibleSources
      .filter((row) => row.metadata.episodeOf === input.uri)
      .sort((left, right) => Number(left.metadata.episodeOrdinal ?? 0) - Number(right.metadata.episodeOrdinal ?? 0));
    if (episodes.length > 0) {
      return {
        uri: input.uri,
        title: input.uri.split("/").at(-1) ?? input.uri,
        contentText: episodes.map((row) => row.contentText).join("\n\n"),
        segmentCount: episodes.length,
      };
    }
    const whole = visibleSources
      .filter((row) => row.uri === input.uri)
      .sort((left, right) => right.createdAt.localeCompare(left.createdAt))[0];
    return whole
      ? { uri: input.uri, title: whole.title, contentText: whole.contentText, segmentCount: 1 }
      : null;
  }

  async search(
    input: SearchInput,
    context?: GraphOperationContext,
    observer?: SearchObserver,
  ): Promise<SearchResult> {
    const provider = input.mode === "lexical" ? null : this.embeddings;

    let result: SearchResult;
    // Mirrors PgGraphStore.search: a semantic-only search must not run (and
    // discard) a lexical pass. No Promise.all here — this driver's lexical arm
    // is synchronous, so there is nothing to overlap.
    if (input.mode === "semantic") {
      result = provider ? await this.semanticSearch(input, provider, context) : { nodes: [], textUnits: [] };
      if (provider) reportSearchArm(observer, "semantic", result.nodes);
    } else if (input.mode === "lexical" || !provider) {
      result = this.lexicalSearch(input, context);
      reportSearchArm(observer, "lexical", result.nodes);
    } else {
      // Reported in the order this driver really produces them: the lexical arm
      // is synchronous here, so it always lands before the embedding call.
      const lexical = this.lexicalSearch(input, context);
      reportSearchArm(observer, "lexical", lexical.nodes);
      const semantic = await this.semanticSearch(input, provider, context);
      reportSearchArm(observer, "semantic", semantic.nodes);
      result = {
        nodes: reciprocalRankFusion(lexical.nodes, semantic.nodes),
        textUnits: reciprocalRankFusion(lexical.textUnits, semantic.textUnits),
      };
    }
    const sourceIds = [...new Set(result.textUnits.map((unit) => unit.sourceId))];
    const sources = sourceIds.length > 0 ? await this.readSourcesByIds(sourceIds, context) : {};
    this.servedUnits.mark(result.textUnits.map((unit) => unit.id), context);
    return { ...result, sources };
  }

  private lexicalSearch(input: SearchInput, context?: GraphOperationContext): SearchResult {
    const query = input.query.toLowerCase().trim();
    // Mirror Postgres: a stop-word-only (or near-empty) query has no tsquery
    // and must not fall back to substring matching — grep serves that need.
    if (query.length < 3 || !hasLexicalSignal(query)) {
      return { nodes: [], textUnits: [] };
    }
    // Content terms of the normalized query drive the fallback below: phrase
    // matching fails for natural-language questions, so require every term
    // first (AND), then any term (OR) — mirroring the pg tsquery fallback.
    // Terms are matched against the tokenized, singularized vocabulary (never
    // raw substrings), the same approximation pg's stemmed tsvector provides.
    const scope = ownerScope(context);
    const allowedOwners = scope.scoped ? new Set(scope.readOwnerIds) : null;
    const terms = retrievalQueryTerms(input.query);
    const types = new Set(input.types ?? []);
    const slugQuery = query.replace(/\s+/g, "-");
    const titlePhrases = new Set(namedTitlePhrases(input.query));
    const scored: Array<{ node: GraphNode; score: number; sequence: number }> = [];
    let sequence = 0;
    for (const node of this.nodes.values()) {
      sequence += 1;
      if (this.deletedNodeIds.has(node.id)) continue;
      if (!this.isReadableOwner(this.nodeOwnerIds.get(node.id), context)) continue;
      if (types.size > 0 && !types.has(node.type)) continue;
      if (!this.nodeMatchesMetadata(node, input.metadata, allowedOwners)) continue;
      const title = node.title.toLowerCase();
      const summary = (node.summary ?? "").toLowerCase();
      const content = (node.content ?? "").toLowerCase();
      let score = 0;
      const named = queryNamesTitle(titlePhrases, node.title);
      if (node.slug === slugQuery) score += 8;
      if (named) score += 6;
      if (title.includes(query)) score += 4;
      if (summary.includes(query)) score += 2;
      if (content.includes(query)) score += 1;
      if (score === 0 && terms.length > 0) {
        const vocabulary = tokenizeForMatch(`${title} ${summary} ${content}`);
        const hits = terms.filter((term) => vocabulary.has(normalizeMatchToken(term)));
        if (hits.length === terms.length) score = 0.9;
        else if (hits.length > 0) score = 0.5 * (hits.length / terms.length);
      }
      if (score === 0) continue;
      // Giant catalog/log pages only surface on a title or slug match.
      if ((node.content?.length ?? 0) > GIANT_CONTENT_CHARS && !title.includes(query) && !named && node.slug !== slugQuery) {
        continue;
      }
      scored.push({ node, score, sequence });
    }
    scored.sort((left, right) => right.score - left.score || left.sequence - right.sequence);

    const textUnits = input.includeTextUnits
      ? [...this.textUnits.values()]
        .filter((unit) => {
          if (!this.sourceMatchesMetadata(unit.sourceId, input.metadata, allowedOwners)) return false;
          // Token matching (not substring): "weddings" must find stored
          // "wedding", and "all" must not find "call" — see the node arm.
          const vocabulary = tokenizeForMatch(unit.text);
          return terms.some((term) => vocabulary.has(normalizeMatchToken(term)));
        })
        .slice(0, input.limit)
      : [];

    return { nodes: scored.slice(0, input.limit).map((entry) => entry.node), textUnits };
  }

  private async semanticSearch(
    input: SearchInput,
    provider: EmbeddingProvider,
    context?: GraphOperationContext,
  ): Promise<SearchResult> {
    // Dual-embed like the pg driver: the raw query preserves question intent,
    // the normalized query sharpens keyword overlap; distance is the min over
    // both vectors.
    const normalized = normalizeRetrievalQuery(input.query);
    const queryTexts = normalized === input.query.trim() ? [input.query] : [input.query, normalized];
    const queryVectors = await provider.embed(queryTexts);
    if (queryVectors.length === 0) return { nodes: [], textUnits: [] };
    const queryDistance = (vector: number[]): number =>
      Math.min(...queryVectors.map((queryVector) => 1 - cosineSimilarity(queryVector, vector)));
    const maxDistance = maxSemanticDistanceFor(input);
    const query = input.query.toLowerCase().trim();
    const slugQuery = query.replace(/\s+/g, "-");
    const types = new Set(input.types ?? []);
    const scope = ownerScope(context);
    const allowedOwners = scope.scoped ? new Set(scope.readOwnerIds) : null;

    const scoredNodes: Array<{ node: GraphNode; distance: number }> = [];
    for (const node of this.nodes.values()) {
      if (this.deletedNodeIds.has(node.id)) continue;
      if (!this.isReadableOwner(this.nodeOwnerIds.get(node.id), context)) continue;
      if (types.size > 0 && !types.has(node.type)) continue;
      if (!this.nodeMatchesMetadata(node, input.metadata, allowedOwners)) continue;
      if (
        (node.content?.length ?? 0) > GIANT_CONTENT_CHARS &&
        !node.title.toLowerCase().includes(query) &&
        node.slug !== slugQuery
      ) {
        continue;
      }
      const vector = await this.embeddingForText(provider, [node.title, node.summary ?? "", node.content ?? ""].filter(Boolean).join("\n"));
      const distance = queryDistance(vector);
      if (distance < maxDistance) scoredNodes.push({ node, distance });
    }
    scoredNodes.sort((left, right) => left.distance - right.distance || left.node.id.localeCompare(right.node.id));

    // Chunks are scored, text units are returned — the pg driver's shape
    // (SEMANTIC_UNIT_SEARCH_SQL): the chunk is the grain worth embedding, the
    // unit is the grain that gets cited. A chunk's units all inherit its
    // distance and come back in ordinal order, capped at the caller's limit.
    const scoredUnits: Array<{ unit: TextUnit; distance: number }> = [];
    if (input.includeTextUnits) {
      const scoredChunks: Array<{ chunk: TextChunk; distance: number }> = [];
      for (const chunk of this.textChunks.values()) {
        if (!this.sourceMatchesMetadata(chunk.sourceId, input.metadata, allowedOwners)) continue;
        const vector = await this.embeddingForText(provider, chunkEmbeddingInput(chunk));
        const distance = queryDistance(vector);
        if (distance < maxDistance) scoredChunks.push({ chunk, distance });
      }
      scoredChunks.sort((left, right) => left.distance - right.distance || left.chunk.id.localeCompare(right.chunk.id));
      for (const { chunk, distance } of scoredChunks.slice(0, input.limit)) {
        for (const unit of this.unitsForChunk(chunk)) scoredUnits.push({ unit, distance });
      }
    }

    return {
      // Distance attached like the pg driver (same 1 - cosine metric) — the
      // declared test double keeps the shape honest so reconcile's distance
      // gate is exercisable without Postgres.
      nodes: scoredNodes.slice(0, input.limit).map((entry) => ({ ...entry.node, distance: entry.distance })),
      textUnits: scoredUnits.slice(0, input.limit).map((entry) => entry.unit),
    };
  }

  /**
   * The text units a chunk covers, in ordinal order. Mirrors the pg driver's
   * range join on (source_id, ordinal), junk lines trimmed the same way — they
   * ride inside a chunk but were never served as evidence.
   */
  private unitsForChunk(chunk: TextChunk): TextUnit[] {
    return [...this.textUnits.values()]
      .filter((unit) =>
        unit.sourceId === chunk.sourceId
        && unit.ordinal >= chunk.firstOrdinal
        && unit.ordinal <= chunk.lastOrdinal
        && isEmbeddableUnitText(unit.text))
      .sort((left, right) => left.ordinal - right.ordinal);
  }

  private async embeddingForText(provider: EmbeddingProvider, text: string): Promise<number[]> {
    const key = `${provider.model}:${sha256(text)}`;
    const cached = this.embeddingCache.get(key);
    if (cached) return cached;
    const [vector] = await provider.embed([text]);
    if (!vector) throw new Error("Embedding provider returned no vector.");
    this.embeddingCache.set(key, vector);
    return vector;
  }

  grep(input: GrepInput, context?: GraphOperationContext): GrepResult {
    const scope = input.scope ?? "all";
    const limit = input.limit ?? 20;
    const regex = compileGrepPattern(input.pattern, input.caseSensitive ?? false);
    const owner = ownerScope(context);
    const allowedOwners = owner.scoped ? new Set(owner.readOwnerIds) : null;
    const matches: GrepMatch[] = [];

    if (scope === "nodes" || scope === "all") {
      for (const node of this.nodes.values()) {
        if (this.deletedNodeIds.has(node.id)) continue;
        if (!this.isReadableOwner(this.nodeOwnerIds.get(node.id), context)) continue;
        if (!this.nodeMatchesMetadata(node, input.metadata, allowedOwners)) continue;
        const fields: Array<["title" | "summary" | "content", string | null]> = [
          ["title", node.title],
          ["summary", node.summary],
          ["content", node.content],
        ];
        for (const [field, value] of fields) {
          if (!value) continue;
          const excerpt = grepExcerpt(value, regex);
          if (excerpt !== null) {
            matches.push({ kind: "node", nodeId: node.id, slug: node.slug, title: node.title, field, excerpt });
            break;
          }
        }
      }
    }

    if (scope === "sources" || scope === "all") {
      for (const unit of this.textUnits.values()) {
        if (!this.sourceMatchesMetadata(unit.sourceId, input.metadata, allowedOwners)) continue;
        const excerpt = grepExcerpt(unit.text, regex);
        if (excerpt === null) continue;
        const source = this.sourceRows.get(unit.sourceId);
        matches.push({
          kind: "source",
          sourceId: unit.sourceId,
          textUnitId: unit.id,
          ordinal: unit.ordinal,
          title: source?.title ?? unit.sourceId,
          uri: source?.uri ?? null,
          metadata: source ? { ...source.metadata } : {},
          field: "text",
          excerpt,
        });
      }
    }

    const served = matches.slice(0, limit);
    this.servedUnits.mark(
      served.flatMap((match) => (match.textUnitId ? [match.textUnitId] : [])),
      context,
    );
    return { matches: served, truncated: matches.length > limit };
  }

  read(input: ReadInput, context?: GraphOperationContext, opts?: { trackAccess?: boolean }): ReadResult | null {
    const nodeId = input.nodeId ?? this.resolveSlugEntry(this.slugIndex, input.slug, context, "read");
    if (!nodeId) return null;
    if (this.deletedNodeIds.has(nodeId)) return null;
    if (!this.isReadableOwner(this.nodeOwnerIds.get(nodeId), context)) return null;
    const stored = this.nodes.get(nodeId);
    if (!stored) return null;

    const revision = input.asOf
      ? [...this.revisions.values()]
        .filter((candidate) =>
          candidate.nodeId === stored.id &&
          Date.parse(candidate.createdAt) <= Date.parse(input.asOf as string)
        )
        .sort((left, right) =>
          Date.parse(right.createdAt) - Date.parse(left.createdAt) ||
          right.revisionNumber - left.revisionNumber
        )[0]
      : undefined;
    if (input.asOf && !revision) return null;

    let node: GraphNode = revision
      ? {
        ...stored,
        title: revision.title ?? stored.title,
        summary: revision.summary,
        content: revision.content,
        revisionId: revision.id,
        updatedAt: revision.createdAt,
      }
      : stored;
    if (opts?.trackAccess ?? true) {
      // The pg driver buffers this bump and drains a window's worth in one
      // statement (src/activation.ts). Here the write is a Map assignment: no
      // round trip, no transaction, no dead tuple to amortize, so there is
      // nothing to batch and the count is always current.
      const activated = {
        ...stored,
        accessCount: stored.accessCount + 1,
        lastAccessedAt: new Date().toISOString(),
      };
      this.nodes.set(activated.id, activated);
      node = { ...node, accessCount: activated.accessCount, lastAccessedAt: activated.lastAccessedAt };
    }

    // Evidence and annotations intentionally remain current for historical fact
    // reads; only title/summary/content are revision-scoped in backlog #18.
    const annotations = [...this.annotations.values()].filter((annotation) => annotation.nodeId === node.id);
    const unitsById = new Map(
      (this.getEvidenceForNodes([node.id], context).get(node.id) ?? []).map((unit) => [unit.id, unit] as const),
    );
    const evidence: Array<TextUnit | GraphSource> = [];
    const referencedSourceIds = new Set<string>();
    for (const annotation of annotations) {
      if (annotation.sourceId) referencedSourceIds.add(annotation.sourceId);
      if (annotation.textUnitId) {
        const textUnit = unitsById.get(annotation.textUnitId);
        if (textUnit) {
          evidence.push(textUnit);
          referencedSourceIds.add(textUnit.sourceId);
        }
        continue;
      }
      if (annotation.sourceId) {
        const source = this.sourceRows.get(annotation.sourceId);
        if (!source) continue;
        const { contentText: _contentText, ...publicSource } = source;
        evidence.push({ ...publicSource, metadata: { ...publicSource.metadata } });
        referencedSourceIds.add(publicSource.id);
      }
    }

    const sources = this.readSourcesByIdsSync([...referencedSourceIds], context);

    // A tracked read is an agent-facing one — its evidence was actually shown,
    // so it counts as served. Internal reads (trackAccess: false) show nothing.
    if (opts?.trackAccess ?? true) {
      this.servedUnits.mark(evidence.filter(isTextUnit).map((unit) => unit.id), context);
    }
    return { ...node, evidence, annotations, sources };
  }

  /**
   * Driver parity with the pg store's buffered activation: nothing is ever
   * pending here, so a flush is a no-op. Callers (shutdown paths, tests) can
   * therefore ask either driver to settle without knowing which one they hold.
   */
  flushActivation(): Promise<void> {
    return Promise.resolve();
  }

  getEvidenceForNodes(
    nodeIds: string[],
    _context?: GraphOperationContext,
    opts?: { query?: string; perNodeLimit?: number },
  ): Map<string, TextUnit[]> {
    const evidence = new Map<string, TextUnit[]>(nodeIds.map((nodeId) => [nodeId, []]));
    for (const nodeId of nodeIds) {
      const annotations = [...this.annotations.values()]
        .filter((annotation) => annotation.nodeId === nodeId && annotation.textUnitId !== null)
        .sort((left, right) => left.createdAt.localeCompare(right.createdAt));
      const units = annotations.flatMap((annotation) => {
        const unit = annotation.textUnitId ? this.textUnits.get(annotation.textUnitId) : undefined;
        return unit ? [unit] : [];
      });
      if (opts?.query) {
        // Ranked mode: token-overlap relevance to the normalized query, best
        // units first, capped per node (default 5).
        const queryTokens = new Set(retrievalQueryTerms(opts.query));
        const perNodeLimit = Math.max(1, Math.trunc(opts.perNodeLimit ?? 5));
        const ranked = units
          .map((unit, index) => ({ unit, index, score: tokenOverlap(queryTokens, tokenSet(unit.text)) }))
          .sort((left, right) => right.score - left.score || left.index - right.index)
          .slice(0, perNodeLimit);
        evidence.set(nodeId, ranked.map((entry) => entry.unit));
      } else {
        evidence.set(nodeId, units);
      }
    }
    return evidence;
  }

  evidenceNodeIds(nodeIds: string[]): Set<string> {
    const requested = new Set(nodeIds);
    return new Set(
      [...this.annotations.values()].flatMap((annotation) =>
        annotation.nodeId && requested.has(annotation.nodeId) ? [annotation.nodeId] : [],
      ),
    );
  }

  evidenceSourceIdsForNodes(
    nodeIds: string[],
    context?: GraphOperationContext,
  ): Map<string, string[]> {
    const scope = ownerScope(context);
    const allowedOwners = scope.scoped ? new Set(scope.readOwnerIds) : null;
    const requested = new Set(nodeIds);
    const byNode = new Map<string, Set<string>>(nodeIds.map((nodeId) => [nodeId, new Set()]));
    if (requested.size === 0) return new Map();

    const addIfVisible = (nodeId: string, sourceId: string | null): void => {
      if (!sourceId) return;
      if (allowedOwners) {
        const sourceOwner = this.sourceOwnerIds.get(sourceId) ?? null;
        if (!sourceOwner || !allowedOwners.has(sourceOwner)) return;
      }
      byNode.get(nodeId)?.add(sourceId);
    };

    for (const annotation of this.annotations.values()) {
      if (!annotation.nodeId || !requested.has(annotation.nodeId)) continue;
      if (annotation.sourceId) addIfVisible(annotation.nodeId, annotation.sourceId);
      if (annotation.textUnitId) {
        const unit = this.textUnits.get(annotation.textUnitId);
        if (unit) addIfVisible(annotation.nodeId, unit.sourceId);
      }
    }

    return new Map([...byNode.entries()].map(([nodeId, ids]) => [nodeId, [...ids]]));
  }

  resolveTextQuote(
    input: { quote: string; sourceId?: string; textUnitId?: string; limit?: number },
    context?: GraphOperationContext,
  ): TextQuoteMatch[] {
    const limit = Math.max(1, Math.min(25, Math.trunc(input.limit ?? 8)));
    const needle = input.quote.toLowerCase();
    const inScope = (unit: TextUnit): boolean =>
      this.isReadableOwner(this.sourceOwnerIds.get(unit.sourceId), context)
      && (!input.sourceId || unit.sourceId === input.sourceId)
      && (!input.textUnitId || unit.id === input.textUnitId);
    const exact = [...this.textUnits.values()]
      .filter((unit) => inScope(unit) && unit.text.toLowerCase().includes(needle))
      .sort((left, right) => left.sourceId.localeCompare(right.sourceId) || left.ordinal - right.ordinal)
      .slice(0, limit)
      .map((unit): TextQuoteMatch => ({ unit, match: "exact", score: 1 }));
    if (exact.length > 0) return exact;

    if (contentTerms(input.quote).length === 0) return [];
    return [...this.textUnits.values()]
      .filter(inScope)
      .map((unit): TextQuoteMatch => ({ unit, match: "fuzzy", score: evidenceSupportScore(input.quote, [unit.text]) }))
      .filter((match) => match.score >= FUZZY_QUOTE_CANDIDATE_FLOOR)
      .sort((left, right) => right.score - left.score || left.unit.id.localeCompare(right.unit.id))
      .slice(0, limit);
  }

  textUnitText(input: { textUnitId: string }, context?: GraphOperationContext): string | null {
    const unit = this.textUnits.get(input.textUnitId);
    if (!unit) return null;
    const scope = ownerScope(context);
    if (scope.scoped && this.sourceOwnerIds.get(unit.sourceId) !== scope.ownerId) return null;
    return unit.text;
  }

  markTextUnitsServed(textUnitIds: string[], context?: GraphOperationContext): void {
    this.servedUnits.mark(textUnitIds, context);
  }

  textUnitWasServed(input: { textUnitId: string }, context?: GraphOperationContext): boolean {
    return this.servedUnits.wasServed(input.textUnitId, context);
  }

  findSimilarTitles(
    title: string,
    limit: number,
    context?: GraphOperationContext,
  ): Array<{ node: GraphNode; score: number }> {
    const queryTokens = tokenSet(normalizeTitleForSimilarity(title));
    const normalizedQuery = normalizeTitleForSimilarity(title);
    const scored: Array<{ node: GraphNode; score: number }> = [];
    for (const node of this.nodes.values()) {
      if (this.deletedNodeIds.has(node.id)) continue;
      if (!this.isReadableOwner(this.nodeOwnerIds.get(node.id), context)) continue;
      const exact = normalizeTitleForSimilarity(node.title) === normalizedQuery;
      const score = exact ? 1 : jaccardSimilarity(queryTokens, tokenSet(normalizeTitleForSimilarity(node.title)));
      if (exact || score > 0.25) scored.push({ node, score });
    }
    scored.sort((left, right) => right.score - left.score || right.node.updatedAt.localeCompare(left.node.updatedAt));
    return scored.slice(0, limit);
  }

  tombstoneNodes(ids: string[], context?: GraphOperationContext): { tombstoned: string[] } {
    const tombstoned: string[] = [];
    for (const id of ids) {
      if (!this.nodes.has(id) || this.deletedNodeIds.has(id)) continue;
      if (!this.isWritableOwner(this.nodeOwnerIds.get(id), context)) continue;
      const now = new Date().toISOString();
      this.deletedNodeIds.add(id);
      // Close validity as well as belief, so the triple is free for a
      // successor; the reason is its own field, never metadata.
      for (const edge of this.edges.values()) {
        if (edge.expiredAt !== null) continue;
        if (edge.fromNodeId !== id && edge.toNodeId !== id) continue;
        if (!this.isWritableOwner(this.edgeOwnerIds.get(edge.id), context)) continue;
        this.edges.set(edge.id, { ...edge, expiredAt: now, validUntil: closeAt(edge, now), invalidationReason: "tombstoned" });
      }
      this.recordEvent("tombstone", id, context, now);
      this.enqueueRequests(maintenanceRequests({ lint: true, embeddings: true }, ownerScope(context)), context);
      tombstoned.push(id);
    }
    return { tombstoned };
  }

  successorOfRetired(slug: string, context?: GraphOperationContext): string | null {
    const retired = this.resolveSlugEntry(this.slugIndex, slug, context, "read");
    if (!retired || !this.deletedNodeIds.has(retired)) return null;
    let found: GraphEdge | null = null;
    for (const edge of this.edges.values()) {
      if (
        edge.predicate === "supersedes"
        && edge.toNodeId === retired
        && !this.deletedNodeIds.has(edge.fromNodeId)
        && this.isReadableOwner(this.nodeOwnerIds.get(edge.fromNodeId), context)
      ) {
        found = edge;
      }
    }
    return found?.fromNodeId ?? null;
  }

  restoreNodes(ids: string[], context?: GraphOperationContext): { restored: string[]; edgeIds: string[] } {
    const restored: string[] = [];
    const edgeIds: string[] = [];
    for (const id of ids) {
      if (!this.deletedNodeIds.has(id)) continue;
      if (!this.isWritableOwner(this.nodeOwnerIds.get(id), context)) continue;
      this.deletedNodeIds.delete(id);
      const now = new Date().toISOString();
      // Latest version per triple, as in Postgres; insertion order is creation order.
      const latest = new Map<string, GraphEdge>();
      for (const edge of this.edges.values()) {
        if (!this.isWritableOwner(this.edgeOwnerIds.get(edge.id), context)) continue;
        if (edge.fromNodeId === id || edge.toNodeId === id) latest.set(`${edge.fromNodeId} ${edge.toNodeId} ${edge.predicate}`, edge);
      }
      const ownerId = ownerScope(context).ownerId;
      for (const edge of latest.values()) {
        if (edge.invalidationReason !== "tombstoned") continue;
        if (this.deletedNodeIds.has(edge.fromNodeId) || this.deletedNodeIds.has(edge.toNodeId)) continue;
        const validFrom = edge.validUntil && edge.validUntil > now ? edge.validUntil : now;
        const revived: GraphEdge = { ...edge, id: randomUUID(), recordedAt: now, validFrom, validUntil: null, expiredAt: null, invalidatedBy: null, invalidationReason: null };
        this.edges.set(revived.id, revived);
        this.edgeOwnerIds.set(revived.id, this.edgeOwnerIds.get(edge.id) ?? ownerId);
        edgeIds.push(revived.id);
      }
      this.recordEvent("restore", id, context, now);
      this.enqueueRequests(maintenanceRequests({ lint: true, embeddings: true }, ownerScope(context)), context);
      restored.push(id);
    }
    return { restored, edgeIds };
  }

  /** When the node's current fact revision was recorded (null if unknown). */
  private currentRevisionCreatedAt(nodeId: string): string | null {
    const node = this.nodes.get(nodeId);
    if (!node) return null;
    return this.revisions.get(node.revisionId)?.createdAt ?? null;
  }

  supersededBy(nodeIds: string[], context?: GraphOperationContext): Map<string, { byNodeId: string; byTitle: string }> {
    const map = new Map<string, { byNodeId: string; byTitle: string }>();
    const wanted = new Set(nodeIds);
    for (const edge of this.edges.values()) {
      if (edge.predicate !== "supersedes" || edge.expiredAt !== null) continue;
      if (!wanted.has(edge.toNodeId)) continue;
      if (!this.isReadableOwner(this.edgeOwnerIds.get(edge.id), context)) continue;
      const by = this.nodes.get(edge.fromNodeId);
      if (!by || this.deletedNodeIds.has(by.id)) continue;
      if (!this.isReadableOwner(this.nodeOwnerIds.get(by.id), context)) continue;
      // A fact revision recorded after the edge re-asserts the target: the
      // edge judged an older belief, so it no longer marks the current one.
      if (supersessionRevivedBy(this.currentRevisionCreatedAt(edge.toNodeId), edge.recordedAt)) continue;
      map.set(edge.toNodeId, { byNodeId: by.id, byTitle: by.title });
    }
    return map;
  }

  neighborhood(input: NeighborhoodInput, context?: GraphOperationContext): NeighborhoodResult {
    const allowedPredicates = new Set(input.predicates ?? []);
    const maxNodes = Math.max(1, Math.min(500, Math.trunc(input.maxNodes ?? 100)));
    const validAt = input.validAt;
    if (
      this.deletedNodeIds.has(input.nodeId)
      || !this.nodes.has(input.nodeId)
      || !this.isReadableOwner(this.nodeOwnerIds.get(input.nodeId), context)
    ) {
      return { nodes: [], edges: [] };
    }
    const levelByNode = new Map<string, number>([[input.nodeId, 0]]);
    const edgeResults = new Map<string, GraphEdge>();
    let frontier = new Set<string>([input.nodeId]);
    const maxDepth = input.depth ?? 1;

    for (let depth = 1; depth <= maxDepth; depth += 1) {
      const next = new Set<string>();
      const sortedEdges = [...this.edges.values()].sort((left, right) => left.id.localeCompare(right.id));
      for (const edge of sortedEdges) {
        if (!this.isReadableOwner(this.edgeOwnerIds.get(edge.id), context)) continue;
        if (!edgeVisible(edge, input.asOf, input.includeExpired ?? false)) continue;
        if (validAt && !edgeValidAt(edge, validAt)) continue;
        if (allowedPredicates.size > 0 && !allowedPredicates.has(edge.predicate)) continue;
        const touchesFrontier = frontier.has(edge.fromNodeId) || frontier.has(edge.toNodeId);
        if (!touchesFrontier) continue;

        edgeResults.set(edge.id, edge);
        for (const nodeId of [edge.fromNodeId, edge.toNodeId]) {
          if (
            !levelByNode.has(nodeId)
            && !this.deletedNodeIds.has(nodeId)
            && this.nodes.has(nodeId)
            && this.isReadableOwner(this.nodeOwnerIds.get(nodeId), context)
          ) {
            levelByNode.set(nodeId, depth);
            next.add(nodeId);
          }
        }
      }
      frontier = next;
      if (frontier.size === 0) break;
    }

    // Deterministic cap: BFS level first, then id — matches the pg ordering.
    const capped = [...levelByNode.entries()]
      .flatMap(([nodeId, level]) => {
        const node = this.nodes.get(nodeId);
        return node ? [{ node, level }] : [];
      })
      .sort((left, right) => left.level - right.level || left.node.id.localeCompare(right.node.id))
      .slice(0, maxNodes);
    const kept = new Set(capped.map((entry) => entry.node.id));

    return {
      nodes: capped.map((entry): NeighborhoodNode => ({ ...entry.node, level: entry.level })),
      edges: [...edgeResults.values()].filter((edge) => kept.has(edge.fromNodeId) && kept.has(edge.toNodeId)),
    };
  }

  /**
   * Mirrors edge_valid_range_excl: one version of a triple per world-time
   * instant, expired versions included. The active version is never a
   * conflict (link() turns the call into a weight update on it).
   */
  private assertNoOverlappingVersion(fromNodeId: string, toNodeId: string, predicate: string, validFrom: string): void {
    const overlapping = [...this.edges.values()]
      .filter((candidate) =>
        candidate.expiredAt !== null
        && candidate.fromNodeId === fromNodeId && candidate.toNodeId === toNodeId && candidate.predicate === predicate
        && intervalCovers(candidate, validFrom))
      .sort((left, right) => (right.validUntil ?? "\uffff").localeCompare(left.validUntil ?? "\uffff"))[0];
    if (overlapping) {
      throw new EdgeValidityConflictError(
        `Cannot link "${predicate}" from ${validFrom}: edge ${overlapping.id} is already valid over that interval. Start the new version at or after its validUntil.`,
        overlapping.id,
      );
    }
  }

  link(input: LinkInput, context?: GraphOperationContext): GraphEdge | null {
    const fromNodeId = input.fromNodeId ?? this.nodeIdForSlug(input.fromSlug, context);
    const toNodeId = input.toNodeId ?? this.nodeIdForSlug(input.toSlug, context);
    if (!fromNodeId || !toNodeId) return null;
    if (
      !this.nodes.has(fromNodeId)
      || !this.nodes.has(toNodeId)
      || this.deletedNodeIds.has(fromNodeId)
      || this.deletedNodeIds.has(toNodeId)
      || !this.isReadableOwner(this.nodeOwnerIds.get(fromNodeId), context)
      || !this.isReadableOwner(this.nodeOwnerIds.get(toNodeId), context)
    ) {
      return null;
    }

    const now = new Date().toISOString();
    const sameTriple = (edge: GraphEdge) =>
      edge.fromNodeId === fromNodeId &&
      edge.toNodeId === toNodeId &&
      edge.predicate === input.predicate;
    const existing = [...this.edges.values()].find((edge) => edge.expiredAt === null && sameTriple(edge));

    const edge: GraphEdge = existing ?? {
      id: randomUUID(),
      fromNodeId,
      toNodeId,
      predicate: input.predicate,
      weight: input.weight,
      recordedAt: now,
      validFrom: input.validFrom ? new Date(input.validFrom).toISOString() : now,
      validUntil: null,
      expiredAt: null,
      invalidatedBy: null,
      invalidationReason: null,
    };

    // Mirrors edge_valid_range_excl: one version of a triple per world-time
    // instant, expired versions included. The active version is not a
    // conflict -- the call becomes a weight update on it, as in Postgres.
    if (!existing) this.assertNoOverlappingVersion(fromNodeId, toNodeId, input.predicate, edge.validFrom ?? now);

    // Mirrors edge_valid_range_check on the superseded edge: its validUntil
    // becomes the successor's validFrom, which therefore cannot precede its
    // own validFrom. Checked before anything is written.
    const previous = input.supersedesEdgeId && input.supersedesEdgeId !== edge.id
      ? this.edges.get(input.supersedesEdgeId)
      : undefined;
    if (previous && previous.expiredAt === null && previous.validFrom !== null && edge.validFrom !== null && edge.validFrom < previous.validFrom) {
      throw new EdgeValidityConflictError(
        `Cannot supersede edge ${previous.id}: the new edge's validFrom (${edge.validFrom}) precedes the superseded edge's validFrom.`,
        previous.id,
      );
    }

    if (!existing) {
      this.edges.set(edge.id, edge);
      this.edgeOwnerIds.set(edge.id, ownerScope(context).ownerId);
      this.recordEvent("link", edge.id, context, now);
      this.enqueueRequests(maintenanceRequests({ lint: true }, ownerScope(context)), context);
    }

    if (previous) {
      this.expireEdge(previous.id, {
        expiredAt: now,
        validUntil: edge.validFrom,
        invalidatedBy: edge.id,
        invalidationReason: "superseded",
      }, context);
    }
    return edge;
  }

  invalidateEdge(input: InvalidateEdgeInput, context?: GraphOperationContext): GraphEdge | null {
    const edge = this.edges.get(input.edgeId);
    if (!edge) return null;
    if (!this.isWritableOwner(this.edgeOwnerIds.get(edge.id), context)) return null;
    if (edge.expiredAt !== null) return edge;
    const now = new Date().toISOString();
    const validUntil = input.validUntil ? new Date(input.validUntil).toISOString() : null;
    if (validUntil !== null && edge.validFrom !== null && validUntil < edge.validFrom) {
      throw new EdgeValidityConflictError(
        `Cannot invalidate edge ${edge.id}: validUntil (${validUntil}) precedes its validFrom (${edge.validFrom}).`,
        edge.id,
      );
    }
    return this.expireEdge(edge.id, {
      expiredAt: now,
      validUntil: validUntil ?? closeAt(edge, now),
      invalidatedBy: null,
      invalidationReason: "invalidated",
    }, context);
  }

  recall(input: RecallInput, context?: GraphOperationContext, options: RecallCallOptions = {}): Promise<RecallResult> {
    return performRecall(this, input, context, { reranker: this.reranker, ...options });
  }

  private expireEdge(
    edgeId: string,
    patch: {
      expiredAt: string;
      validUntil: string | null;
      invalidatedBy: string | null;
      invalidationReason: NonNullable<GraphEdge["invalidationReason"]>;
    },
    context?: GraphOperationContext,
  ): GraphEdge | null {
    const edge = this.edges.get(edgeId);
    if (!edge || edge.expiredAt !== null) return edge ?? null;
    const expired: GraphEdge = {
      ...edge,
      expiredAt: patch.expiredAt,
      validUntil: patch.validUntil,
      invalidatedBy: patch.invalidatedBy,
      invalidationReason: patch.invalidationReason,
    };
    this.edges.set(expired.id, expired);
    this.recordEvent("invalidate_edge", expired.id, context, patch.expiredAt);
    this.enqueueRequests(maintenanceRequests({ lint: true }, ownerScope(context)), context);
    return expired;
  }

  capture(input: CaptureInput, context?: GraphOperationContext): GraphNode {
    // Postgres parity: the whole write is one transaction there, so a bogus
    // evidence ref must leave no node behind here either. Check every ref
    // before the first mutation.
    for (const evidence of input.evidence) this.assertEvidenceRefs(evidence, context);

    const ownerId = ownerScope(context).ownerId;
    const now = new Date().toISOString();
    const id = randomUUID();
    const revisionId = randomUUID();
    const baseSlug = slugify(input.title);
    const slug = this.uniqueSlug(baseSlug, ownerId);
    const node: GraphNode = {
      id,
      type: input.type,
      slug,
      title: input.title,
      summary: input.summary,
      content: input.content ?? null,
      revisionId,
      updatedAt: now,
      accessCount: 0,
      lastAccessedAt: null,
      metadata: mergeCallerNodeMetadata(undefined, input.metadata),
    };

    this.nodes.set(id, node);
    this.nodeOwnerIds.set(id, ownerId);
    this.slugIndex.set(ownerSlugKey(ownerId, slug), id);
    this.revisions.set(revisionId, {
      id: revisionId,
      nodeId: id,
      revisionNumber: 1,
      title: node.title,
      summary: node.summary,
      content: node.content,
      createdAt: now,
    });
    this.recordEvent("capture", id, context, now);
    this.enqueueRequests(maintenanceRequests({ lint: true, embeddings: true }, ownerScope(context)), context);
    this.enqueueRequests([reconcileRequest(id, ownerScope(context))], context);

    for (const evidence of input.evidence) {
      const annotationInput: AnnotateInput = {
        motivation: "supports",
        nodeId: id,
        body: {},
        selector: evidence.selector,
      };
      if (evidence.sourceId) annotationInput.sourceId = evidence.sourceId;
      if (evidence.textUnitId) annotationInput.textUnitId = evidence.textUnitId;
      this.annotate(annotationInput, context);
    }

    for (const link of input.links) {
      this.link({ fromNodeId: id, toSlug: link.toSlug, predicate: link.predicate, weight: 1 }, context);
    }

    return node;
  }

  /**
   * Parity with Postgres's FK constraints: annotations must point at real
   * rows, and a bogus ref is the named error, not a silent store.
   */
  private assertEvidenceRefs(
    input: { sourceId?: string | null | undefined; textUnitId?: string | null | undefined; nodeId?: string | null | undefined },
    context?: GraphOperationContext,
  ): void {
    if (input.sourceId != null && !this.sourceRows.has(input.sourceId)) {
      throw new UnknownEvidenceReferenceError(`annotation references an unknown source: ${input.sourceId}`);
    }
    if (input.textUnitId != null && !this.textUnits.has(input.textUnitId)) {
      throw new UnknownEvidenceReferenceError(`annotation references an unknown text unit: ${input.textUnitId}`);
    }
    if (input.nodeId != null && (!this.nodes.has(input.nodeId) || this.deletedNodeIds.has(input.nodeId))) {
      throw new UnknownEvidenceReferenceError(`annotation references an unknown node: ${input.nodeId}`);
    }
    // Owner parity with Postgres for what this driver tracks (sources, and so
    // their units): a scoped caller citing another owner's row gets the same
    // error as citing a nonexistent one, so existence never leaks.
    const scope = ownerScope(context);
    if (scope.scoped) {
      if (input.nodeId != null && !this.isReadableOwner(this.nodeOwnerIds.get(input.nodeId), context)) {
        throw new UnknownEvidenceReferenceError(`annotation references an unknown node: ${input.nodeId}`);
      }
      const cited = [input.sourceId, input.textUnitId != null ? this.textUnits.get(input.textUnitId)?.sourceId : undefined];
      if (cited.some((sourceId) => sourceId != null && this.sourceOwnerIds.get(sourceId) !== scope.ownerId)) {
        throw new UnknownEvidenceReferenceError(
          `annotation references an unknown source/text-unit: sourceId=${input.sourceId ?? "null"} textUnitId=${input.textUnitId ?? "null"}`,
        );
      }
    }
  }

  annotate(input: AnnotateInput, context?: GraphOperationContext): GraphAnnotation {
    this.assertEvidenceRefs(input, context);
    const now = new Date().toISOString();
    const annotation: GraphAnnotation = {
      id: randomUUID(),
      motivation: input.motivation,
      sourceId: input.sourceId ?? null,
      textUnitId: input.textUnitId ?? null,
      nodeId: input.nodeId ?? null,
      body: input.body,
      selector: input.selector,
      createdAt: now,
    };
    this.annotations.set(annotation.id, annotation);
    this.annotationOwnerIds.set(annotation.id, ownerScope(context).ownerId);
    this.recordEvent("annotate", annotation.id, context, now);
    this.enqueueRequests(maintenanceRequests({ lint: true }, ownerScope(context)), context);
    return annotation;
  }

  update(
    input: UpdateInput,
    context?: GraphOperationContext,
  ): GraphNode | { conflict: true; currentRevisionId: string } | null {
    const existing = this.nodes.get(input.nodeId);
    if (!existing || this.deletedNodeIds.has(input.nodeId)) return null;
    if (!this.isWritableOwner(this.nodeOwnerIds.get(existing.id), context)) return null;
    if (existing.revisionId !== input.baseRevisionId) {
      return { conflict: true, currentRevisionId: existing.revisionId };
    }
    // Same rule as capture: nothing mutates until every evidence ref resolves.
    for (const evidence of input.evidence ?? []) this.assertEvidenceRefs(evidence, context);
    // Postgres rolls the revision back when a link's validity conflicts; here
    // the check has to run before the first mutation to give the same result.
    for (const link of input.links ?? []) {
      const toNodeId = this.nodeIdForSlug(link.toSlug, context);
      if (!toNodeId) continue;
      const active = [...this.edges.values()].some((edge) =>
        edge.expiredAt === null && edge.fromNodeId === existing.id && edge.toNodeId === toNodeId && edge.predicate === link.predicate);
      if (!active) this.assertNoOverlappingVersion(existing.id, toNodeId, link.predicate, new Date().toISOString());
    }

    const nodeOwnerId = this.nodeOwnerIds.get(existing.id) ?? null;
    const now = new Date().toISOString();
    const titleChanged = input.title !== undefined && input.title !== existing.title;
    const summaryChanged = input.summary !== undefined && input.summary !== existing.summary;
    const contentChanged = input.content !== undefined && input.content !== existing.content;
    const factChanged = titleChanged || summaryChanged || contentChanged;
    const revisionId = factChanged ? randomUUID() : existing.revisionId;
    let slug = existing.slug;
    if (input.slug) {
      const base = slugify(input.slug);
      const owner = this.slugIndex.get(ownerSlugKey(nodeOwnerId, base));
      slug = !owner || owner === existing.id ? base : this.uniqueSlug(base, nodeOwnerId);
    }
    const updated: GraphNode = {
      ...existing,
      title: input.title ?? existing.title,
      summary: input.summary ?? existing.summary,
      content: input.content ?? existing.content,
      slug,
      revisionId,
      updatedAt: now,
      metadata: mergeCallerNodeMetadata(existing.metadata, input.metadata),
    };
    this.nodes.set(updated.id, updated);
    if (slug !== existing.slug) {
      this.slugIndex.delete(ownerSlugKey(nodeOwnerId, existing.slug));
      this.slugIndex.set(ownerSlugKey(nodeOwnerId, slug), updated.id);
    }
    if (factChanged) {
      const revisionNumber = 1 + Math.max(
        0,
        ...[...this.revisions.values()]
          .filter((revision) => revision.nodeId === updated.id)
          .map((revision) => revision.revisionNumber),
      );
      this.revisions.set(revisionId, {
        id: revisionId,
        nodeId: updated.id,
        revisionNumber,
        title: updated.title,
        summary: updated.summary,
        content: updated.content,
        createdAt: now,
      });
    }
    for (const evidence of input.evidence ?? []) {
      const annotationInput: AnnotateInput = {
        motivation: "supports",
        nodeId: updated.id,
        body: {},
        selector: evidence.selector,
      };
      if (evidence.sourceId) annotationInput.sourceId = evidence.sourceId;
      if (evidence.textUnitId) annotationInput.textUnitId = evidence.textUnitId;
      this.annotate(annotationInput, context);
    }
    for (const link of input.links ?? []) {
      this.link({ fromNodeId: updated.id, toSlug: link.toSlug, predicate: link.predicate, weight: 1 }, context);
    }
    this.recordEvent("update", updated.id, context, now);
    this.enqueueRequests(maintenanceRequests({ lint: true, embeddings: true }, ownerScope(context)), context);
    // Preserve reconcile cadence: only body changes introduce claims to judge.
    if (contentChanged) this.enqueueRequests([reconcileRequest(updated.id, ownerScope(context))], context);
    return updated;
  }

  project(input: ProjectInput, context?: GraphOperationContext): ProjectResult | null {
    const node = this.nodes.get(input.nodeId);
    if (!node || this.deletedNodeIds.has(node.id)) return null;
    if (!this.isReadableOwner(this.nodeOwnerIds.get(node.id), context)) return null;
    const neighborhood = this.neighborhood({ nodeId: node.id, depth: input.depth }, context);
    // Projection is a system read; it must not inflate access activation.
    const evidence = this.read({ nodeId: node.id }, context, { trackAccess: false })?.evidence.filter(isTextUnit) ?? [];

    if (input.format === "mind_map") {
      return { format: "mind_map", ...neighborhood };
    }

    // markdown and agent_context both carry the evidence text — that is a serve.
    this.servedUnits.mark(evidence.map((unit) => unit.id), context);

    if (input.format === "agent_context") {
      return {
        format: "agent_context",
        context: renderAgentContext(node, evidence, neighborhood),
        evidence,
      };
    }

    return {
      format: "markdown",
      content: renderMarkdownProjection(node, evidence, neighborhood),
    };
  }

  timeline(context?: GraphOperationContext): GraphEvent[] {
    return this.eventLog
      .filter((event) => this.isWritableOwner(this.eventOwnerIds.get(event.id), context))
      .sort((a, b) => b.createdAt.localeCompare(a.createdAt));
  }

  events(input: EventFeedInput = { limit: 100 }, context?: GraphOperationContext): GraphEventFeed {
    const after = input.afterCursor ? decodeEventCursor(input.afterCursor) : null;
    const descending = input.order === "desc";
    let sorted = this.eventLog
      .filter((event) => this.isWritableOwner(this.eventOwnerIds.get(event.id), context))
      .sort(compareEventsAsc);
    if (descending) sorted = sorted.reverse();
    const filtered = after
      ? sorted.filter((event) => (descending
        ? compareEventToCursor(event, after) < 0
        : compareEventToCursor(event, after) > 0))
      : sorted;
    const page = filtered.slice(0, input.limit);
    const last = page.at(-1);
    return {
      events: page,
      nextCursor: last ? encodeEventCursor(last) : input.afterCursor ?? null,
      hasMore: filtered.length > page.length,
    };
  }

  eventStats(context?: GraphOperationContext): GraphEventStats {
    const writeActions = new Set(WRITE_ACTIONS);
    const perDay = new Map<string, { date: string; total: number; writes: number }>();
    const actions = new Map<string, number>();
    let total = 0;
    for (const event of this.eventLog) {
      if (!this.isWritableOwner(this.eventOwnerIds.get(event.id), context)) continue;
      if (isSmokeEvent(event)) continue;
      const date = event.createdAt.slice(0, 10);
      const entry = perDay.get(date) ?? { date, total: 0, writes: 0 };
      entry.total += 1;
      if (writeActions.has(event.action)) entry.writes += 1;
      perDay.set(date, entry);
      actions.set(event.action, (actions.get(event.action) ?? 0) + 1);
      total += 1;
    }
    return {
      total,
      perDay: [...perDay.values()].sort((left, right) => left.date.localeCompare(right.date)),
      actions: [...actions.entries()]
        .map(([key, count]) => ({ key, count }))
        .sort((left, right) => right.count - left.count || left.key.localeCompare(right.key)),
    };
  }

  leaderboard(
    context?: GraphOperationContext,
    options: LeaderboardOptions = {},
  ): LeaderboardEntry[] {
    const mode = options.mode ?? "agents";
    const days = Math.max(1, options.days ?? 30);
    const limit = Math.max(1, Math.min(20, options.limit ?? 8));
    const cutoffMs = Date.now() - days * 24 * 60 * 60 * 1000;

    const validEvents = this.eventLog.filter((event) => {
      if (!this.isWritableOwner(this.eventOwnerIds.get(event.id), context)) return false;
      if (isSmokeEvent(event)) return false;
      if (LEADERBOARD_JOB_ACTIONS.has(event.action)) return false;
      const handle = (event.actorHandle ?? event.actorId ?? "").trim();
      if (handle && LEADERBOARD_SYSTEM_ACTORS.has(handle)) return false;
      if (mode === "team" && !handle) return false;
      return true;
    });

    const recentEvents = validEvents.filter((event) => {
      const ts = Date.parse(event.createdAt);
      return Number.isFinite(ts) && ts >= cutoffMs;
    });
    const scopedEvents = recentEvents.length > 0 ? recentEvents : validEvents;

    // Map each captured live node to the contributor key that created it so
    // node accessCount rolls up into real recalls without N+1 queries.
    const keyForEvent = (event: GraphEvent): { id: string; name: string; kind: "member" | "agent" } => {
      const handle = (event.actorHandle ?? event.actorId ?? "").trim();
      if (mode === "team") {
        const name = formatMemberName({ handle });
        return { id: handle || name.toLowerCase(), name, kind: "member" };
      }
      const rawKey = resolveAgentKey(handle, event.interfaceId);
      const name = formatAgentName(rawKey);
      return { id: name.toLowerCase().replace(/\s+/g, "-"), name, kind: "agent" };
    };

    const nodeCreatorKey = new Map<string, string>();
    for (const event of validEvents) {
      if (event.entityTable === "node" && event.action === "capture" && !nodeCreatorKey.has(event.entityId)) {
        nodeCreatorKey.set(event.entityId, keyForEvent(event).id);
      }
    }

    const nodeRecallsByKey = new Map<string, number>();
    for (const [nodeId, creatorKey] of nodeCreatorKey) {
      if (this.deletedNodeIds.has(nodeId)) continue;
      if (!this.isWritableOwner(this.nodeOwnerIds.get(nodeId), context)) continue;
      const node = this.nodes.get(nodeId);
      if (!node || node.accessCount <= 0) continue;
      nodeRecallsByKey.set(creatorKey, (nodeRecallsByKey.get(creatorKey) ?? 0) + node.accessCount);
    }

    const buckets = new Map<
      string,
      { entry: LeaderboardEntry; days: Set<string> }
    >();

    for (const event of scopedEvents) {
      const { id, name, kind } = keyForEvent(event);
      let bucket = buckets.get(id);
      if (!bucket) {
        bucket = {
          entry: {
            id,
            name,
            kind,
            memoriesSaved: 0,
            recalls: nodeRecallsByKey.get(id) ?? 0,
            sourcesAdded: 0,
            activeDays: 0,
            lastActiveAt: null,
          },
          days: new Set<string>(),
        };
        buckets.set(id, bucket);
      }
      if (LEADERBOARD_MEMORY_ACTIONS.has(event.action)) bucket.entry.memoriesSaved += 1;
      else if (event.action === "ingest") bucket.entry.sourcesAdded += 1;
      else if (event.action === "recall") bucket.entry.recalls += 1;

      bucket.days.add(event.createdAt.slice(0, 10));
      if (!bucket.entry.lastActiveAt || event.createdAt > bucket.entry.lastActiveAt) {
        bucket.entry.lastActiveAt = event.createdAt;
      }
    }

    const entries: LeaderboardEntry[] = [];
    for (const bucket of buckets.values()) {
      bucket.entry.activeDays = bucket.days.size;
      entries.push(bucket.entry);
    }

    return sortLeaderboard(entries, limit);
  }

  lint(context?: GraphOperationContext): GraphLintReport {
    const snapshot = this.exportGraph(context);
    const live = new Set(snapshot.nodes.map((node) => node.id));
    const degree = new Map(snapshot.nodes.map((node) => [node.id, 0]));
    for (const edge of snapshot.edges) {
      degree.set(edge.fromNodeId, (degree.get(edge.fromNodeId) ?? 0) + 1);
      degree.set(edge.toNodeId, (degree.get(edge.toNodeId) ?? 0) + 1);
    }
    const annotations = [...this.annotations.values()].filter((annotation) =>
      this.isWritableOwner(this.annotationOwnerIds.get(annotation.id), context),
    );
    const titleCounts = new Map<string, number>();
    for (const node of snapshot.nodes) titleCounts.set(node.title.toLowerCase(), (titleCounts.get(node.title.toLowerCase()) ?? 0) + 1);
    const activeEdges = [...this.edges.values()].filter(
      (edge) => edge.expiredAt === null && this.isWritableOwner(this.edgeOwnerIds.get(edge.id), context),
    );

    return buildLintReport({
      nodes: snapshot.nodes.length,
      edges: snapshot.edges.length,
      orphans: snapshot.nodes.filter((node) => (degree.get(node.id) ?? 0) === 0),
      missingEvidence: snapshot.nodes.filter((node) => !annotations.some((annotation) => annotation.nodeId === node.id)),
      duplicateTitles: [...titleCounts].filter(([, count]) => count > 1).map(([title, count]) => ({ title, count })),
      danglingEdgeIds: activeEdges.filter((edge) => !live.has(edge.fromNodeId) || !live.has(edge.toNodeId)).map((edge) => edge.id),
      cited: snapshot.nodes.flatMap((node) => {
        const units = annotations
          .filter((annotation) => annotation.nodeId === node.id && annotation.textUnitId !== null)
          .map((annotation) => this.textUnits.get(annotation.textUnitId as string)?.text)
          .filter((text): text is string => typeof text === "string");
        return units.length ? [{ id: node.id, title: node.title, nodeText: lintNodeText(node), units }] : [];
      }),
      revivedSupersessions: activeEdges.flatMap((edge) => {
        const from = this.nodes.get(edge.fromNodeId);
        const to = this.nodes.get(edge.toNodeId);
        if (edge.predicate !== "supersedes" || !from || !to || !live.has(from.id) || !live.has(to.id)) return [];
        return supersessionRevivedBy(this.currentRevisionCreatedAt(to.id), edge.recordedAt)
          ? [{ edgeId: edge.id, fromTitle: from.title, toTitle: to.title }]
          : [];
      }),
      // A flag whose node or counterpart has since been tombstoned is skipped, mirroring pg's join.
      reconcileFlags: [...this.reconcileFlags].flatMap(([nodeId, flags]) => {
        const node = this.nodes.get(nodeId);
        if (!node || !live.has(nodeId)) return [];
        return flags.flatMap((flag) => {
          const other = this.nodes.get(flag.otherNodeId);
          return other && live.has(other.id) ? [{ code: flag.code, node, other, detail: flag.detail }] : [];
        });
      }),
    });
  }


  recordReconcileFlags(input: { nodeId: string; flags: ReconcileFlag[] }, _context?: GraphOperationContext): void {
    // Replace, never append: the pass that just ran is the whole truth about
    // this node. The driver is single-user, so there is no owner to key on.
    if (input.flags.length === 0) this.reconcileFlags.delete(input.nodeId);
    else this.reconcileFlags.set(input.nodeId, input.flags.map((flag) => ({ ...flag, detail: flag.detail.slice(0, 500) })));
  }

  exportMarkdown(context?: GraphOperationContext): Record<string, string> {
    const files: Record<string, string> = {};
    for (const node of this.nodes.values()) {
      if (this.deletedNodeIds.has(node.id)) continue;
      if (!this.isWritableOwner(this.nodeOwnerIds.get(node.id), context)) continue;
      const projected = this.project({ nodeId: node.id, format: "markdown", depth: 1 }, context);
      if (projected?.format === "markdown") {
        files[`${node.slug}.md`] = projected.content;
      }
    }
    return files;
  }

  /**
   * Memories per day, dated by first write.
   *
   * There is no created_at on the in-memory node, so the first revision stands
   * in for it — which is the same instant: a node and its revision 1 are
   * written together. Later revisions are ignored on purpose, so an edit never
   * moves a memory to the day it was edited.
   */
  memoryDays(context?: GraphOperationContext): MemoryDay[] {
    const firstWrite = new Map<string, string>();
    for (const revision of this.revisions.values()) {
      const current = firstWrite.get(revision.nodeId);
      if (current === undefined || revision.createdAt < current) {
        firstWrite.set(revision.nodeId, revision.createdAt);
      }
    }
    const counts = new Map<string, number>();
    for (const node of this.nodes.values()) {
      if (this.deletedNodeIds.has(node.id)) continue;
      if (!this.isWritableOwner(this.nodeOwnerIds.get(node.id), context)) continue;
      const written = firstWrite.get(node.id) ?? node.updatedAt;
      const date = written.slice(0, 10);
      counts.set(date, (counts.get(date) ?? 0) + 1);
    }
    return [...counts.entries()]
      .map(([date, memories]) => ({ date, memories }))
      .sort((left, right) => left.date.localeCompare(right.date));
  }

  memoryTimestamps(context?: GraphOperationContext): MemoryTimestamp[] {
    const firstWrite = new Map<string, string>();
    for (const revision of this.revisions.values()) {
      const current = firstWrite.get(revision.nodeId);
      if (current === undefined || revision.createdAt < current) {
        firstWrite.set(revision.nodeId, revision.createdAt);
      }
    }
    const rows: MemoryTimestamp[] = [];
    for (const node of this.nodes.values()) {
      if (this.deletedNodeIds.has(node.id)) continue;
      if (!this.isWritableOwner(this.nodeOwnerIds.get(node.id), context)) continue;
      rows.push({
        id: node.id,
        type: node.type,
        createdAt: firstWrite.get(node.id) ?? node.updatedAt,
      });
    }
    rows.sort((left, right) => left.createdAt.localeCompare(right.createdAt) || left.id.localeCompare(right.id));
    return rows;
  }

  exportGraph(context?: GraphOperationContext, options?: { includeContent?: boolean; includeViews?: boolean }): GraphSnapshot {
    const includeContent = options?.includeContent ?? true;
    const includeViews = options?.includeViews ?? true;
    const nodes = [...this.nodes.values()]
      .filter((node) => !this.deletedNodeIds.has(node.id) && this.isWritableOwner(this.nodeOwnerIds.get(node.id), context))
      .sort((left, right) => left.slug.localeCompare(right.slug))
      .map((node) => (includeContent ? node : { ...node, content: null }));
    const nodeIds = new Set(nodes.map((node) => node.id));
    const edges = [...this.edges.values()]
      .filter((edge) => edge.expiredAt === null && this.isWritableOwner(this.edgeOwnerIds.get(edge.id), context))
      .filter((edge) => nodeIds.has(edge.fromNodeId) && nodeIds.has(edge.toNodeId))
      .sort((left, right) => `${left.predicate}:${left.id}`.localeCompare(`${right.predicate}:${right.id}`));
    const views = includeViews
      ? [...this.graphViews.values()]
          .filter((view) => this.isWritableOwner(this.viewOwnerIds.get(view.id), context))
          .sort((left, right) => left.slug.localeCompare(right.slug))
      : [];
    return { nodes, edges, views };
  }

  private buildLiveGraphIndex(context?: GraphOperationContext) {
    const liveNodes = [...this.nodes.values()].filter(
      (node) => !this.deletedNodeIds.has(node.id) && this.isWritableOwner(this.nodeOwnerIds.get(node.id), context),
    );
    const liveNodeById = new Map(liveNodes.map((node) => [node.id, node]));
    const activeEdges = [...this.edges.values()].filter(
      (edge) =>
        edge.expiredAt === null &&
        this.isWritableOwner(this.edgeOwnerIds.get(edge.id), context) &&
        liveNodeById.has(edge.fromNodeId) &&
        liveNodeById.has(edge.toNodeId),
    );
    const degree = new Map<string, number>();
    const supersessionsByTarget = new Map<string, LightweightSupersession[]>();
    for (const edge of activeEdges) {
      if (edge.fromNodeId !== edge.toNodeId) {
        degree.set(edge.fromNodeId, (degree.get(edge.fromNodeId) ?? 0) + 1);
        degree.set(edge.toNodeId, (degree.get(edge.toNodeId) ?? 0) + 1);
      }
      if (edge.predicate === "supersedes") {
        const fromNode = liveNodeById.get(edge.fromNodeId);
        if (fromNode) {
          const list = supersessionsByTarget.get(edge.toNodeId);
          const entry: LightweightSupersession = { recordedAt: edge.recordedAt, fromTitle: fromNode.title };
          if (list) list.push(entry);
          else supersessionsByTarget.set(edge.toNodeId, [entry]);
        }
      }
    }

    const flagCodesFor = (nodeId: string): ReconcileFlagCode[] => {
      const raw = this.reconcileFlags.get(nodeId);
      if (!raw || raw.length === 0) return [];
      const codes: ReconcileFlagCode[] = [];
      for (const flag of raw) {
        if (liveNodeById.has(flag.otherNodeId)) codes.push(flag.code);
      }
      return codes;
    };

    const resolveRef = (ref: string | undefined): string | null => {
      if (!ref) return null;
      const trimmed = ref.trim();
      if (!trimmed) return null;
      if (liveNodeById.has(trimmed)) return trimmed;
      const bySlug = this.resolveSlugEntry(this.slugIndex, trimmed, context, "write");
      return bySlug && liveNodeById.has(bySlug) ? bySlug : null;
    };

    const nowMs = Date.now();
    const toSkeletonNode = (node: GraphNode): GraphSkeletonNode => {
      const deg = degree.get(node.id) ?? 0;
      const vitality = classifySkeletonNodeVitality({
        node,
        degree: deg,
        reconcileFlagCodes: flagCodesFor(node.id),
        supersessions: supersessionsByTarget.get(node.id),
        nowMs,
      });
      return {
        id: node.id,
        type: node.type,
        slug: node.slug,
        title: node.title,
        updatedAt: node.updatedAt,
        accessCount: node.accessCount,
        lastAccessedAt: node.lastAccessedAt,
        degree: deg,
        vitality,
      };
    };

    const toSkeletonEdge = (edge: GraphEdge): GraphSkeletonEdge => ({
      id: edge.id,
      fromNodeId: edge.fromNodeId,
      toNodeId: edge.toNodeId,
      predicate: edge.predicate,
      weight: edge.weight,
    });

    return {
      liveNodes,
      liveNodeById,
      activeEdges,
      degree,
      resolveRef,
      toSkeletonNode,
      toSkeletonEdge,
    };
  }

  graphSkeleton(context?: GraphOperationContext, options?: GraphSkeletonOptions): GraphSkeletonResult {
    const limit = Math.max(1, Math.min(1000, Math.trunc(options?.limit ?? 180)));
    const {
      liveNodes,
      liveNodeById,
      activeEdges,
      resolveRef,
      toSkeletonNode,
      toSkeletonEdge,
    } = this.buildLiveGraphIndex(context);

    const byType: Record<string, number> = {};
    let orphans = 0;
    let review = 0;
    const skeletonById = new Map<string, GraphSkeletonNode>();
    const candidates = liveNodes.map((node) => {
      byType[node.type] = (byType[node.type] ?? 0) + 1;
      const stub = toSkeletonNode(node);
      skeletonById.set(node.id, stub);
      if (stub.degree === 0) orphans += 1;
      const isReview =
        node.type !== "view" &&
        (stub.vitality === "fading" || stub.vitality === "contested" || stub.vitality === "superseded");
      if (isReview) review += 1;
      return {
        id: node.id,
        degree: stub.degree,
        accessCount: node.accessCount,
        updatedAt: node.updatedAt,
        isReview,
      };
    });

    const totals: GraphTotals = {
      nodes: liveNodes.length,
      edges: activeEdges.length,
      review,
      orphans,
      byType,
    };

    const focusId = resolveRef(options?.focus);
    const selectedIds = selectSkeletonNodeIds({
      nodes: candidates,
      edges: activeEdges,
      limit,
      focusId,
      totalNodes: liveNodes.length,
    });
    const selectedSet = new Set(selectedIds);

    const nodes = selectedIds
      .filter((id) => liveNodeById.has(id))
      .map((id) => skeletonById.get(id)!);
    const edges = activeEdges
      .filter((edge) => edge.fromNodeId !== edge.toNodeId && selectedSet.has(edge.fromNodeId) && selectedSet.has(edge.toNodeId))
      .sort((left, right) => `${left.predicate}:${left.id}`.localeCompare(`${right.predicate}:${right.id}`))
      .map(toSkeletonEdge);

    return {
      nodes,
      edges,
      truncated: nodes.length < totals.nodes,
      totals,
    };
  }

  searchGraphStubs(context?: GraphOperationContext, options?: SearchGraphStubsOptions): GraphSkeletonNode[] {
    const q = (options?.q ?? "").trim().toLowerCase();
    if (q.length < 2) return [];
    const limit = Math.max(1, Math.min(50, Math.trunc(options?.limit ?? 12)));
    const { liveNodes, degree, toSkeletonNode } = this.buildLiveGraphIndex(context);

    const matched: Array<{ node: GraphNode; rank: number; deg: number }> = [];
    for (const node of liveNodes) {
      const titleLower = node.title.toLowerCase();
      const slugLower = node.slug.toLowerCase();
      let rank = -1;
      if (titleLower === q || slugLower === q) rank = 0;
      else if (titleLower.startsWith(q) || slugLower.startsWith(q)) rank = 1;
      else if (titleLower.includes(q) || slugLower.includes(q)) rank = 2;
      if (rank >= 0) {
        matched.push({ node, rank, deg: degree.get(node.id) ?? 0 });
      }
    }

    matched.sort(
      (a, b) =>
        a.rank - b.rank ||
        b.deg - a.deg ||
        b.node.accessCount - a.node.accessCount ||
        b.node.updatedAt.localeCompare(a.node.updatedAt) ||
        a.node.id.localeCompare(b.node.id),
    );

    return matched.slice(0, limit).map((entry) => toSkeletonNode(entry.node));
  }

  expandGraph(context?: GraphOperationContext, options?: ExpandGraphOptions): ExpandGraphResult {
    const focusRef = options?.focus?.trim() || undefined;
    const rawIds = options?.ids ?? [];
    const depth: 1 | 2 = options?.depth ?? (focusRef ? 2 : 1);
    const limit = Math.max(1, Math.min(300, Math.trunc(options?.limit ?? 80)));

    const {
      liveNodeById,
      activeEdges,
      degree,
      resolveRef,
      toSkeletonNode,
      toSkeletonEdge,
    } = this.buildLiveGraphIndex(context);

    const seedIds: string[] = [];
    const seedSet = new Set<string>();
    const addSeed = (ref: string | undefined) => {
      const resolved = resolveRef(ref);
      if (resolved && !seedSet.has(resolved)) {
        seedSet.add(resolved);
        seedIds.push(resolved);
      }
    };
    addSeed(focusRef);
    for (const id of rawIds) addSeed(id);
    if (seedIds.length === 0) return { nodes: [], edges: [] };

    const adj = new Map<string, Array<{ to: string; weight: number }>>();
    for (const edge of activeEdges) {
      if (edge.fromNodeId === edge.toNodeId) continue;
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
    for (const seedId of seedIds) {
      if (selected.size >= limit) break;
      selected.add(seedId);
    }

    let frontier = [...selected];
    for (let hop = 0; hop < depth && selected.size < limit && frontier.length > 0; hop += 1) {
      const candidateWeight = new Map<string, number>();
      for (const nodeId of frontier) {
        for (const edge of adj.get(nodeId) ?? []) {
          if (selected.has(edge.to)) continue;
          const prev = candidateWeight.get(edge.to);
          if (prev === undefined || edge.weight > prev) candidateWeight.set(edge.to, edge.weight);
        }
      }
      const ranked = [...candidateWeight.entries()]
        .map(([id, weight]) => ({ node: liveNodeById.get(id)!, weight, deg: degree.get(id) ?? 0 }))
        .sort(
          (a, b) =>
            b.weight - a.weight ||
            b.deg - a.deg ||
            b.node.accessCount - a.node.accessCount ||
            b.node.updatedAt.localeCompare(a.node.updatedAt) ||
            a.node.id.localeCompare(b.node.id),
        );
      const nextFrontier: string[] = [];
      for (const entry of ranked) {
        if (selected.size >= limit) break;
        selected.add(entry.node.id);
        nextFrontier.push(entry.node.id);
      }
      frontier = nextFrontier;
    }

    const nodes = [...selected].map((id) => toSkeletonNode(liveNodeById.get(id)!));
    const edges = activeEdges
      .filter((edge) => edge.fromNodeId !== edge.toNodeId && selected.has(edge.fromNodeId) && selected.has(edge.toNodeId))
      .sort((left, right) => `${left.predicate}:${left.id}`.localeCompare(`${right.predicate}:${right.id}`))
      .map(toSkeletonEdge);

    return { nodes, edges };
  }

  createView(input: CreateViewInput, context?: GraphOperationContext): GraphViewSnapshot {
    const ownerId = ownerScope(context).ownerId;
    const now = new Date().toISOString();
    const id = randomUUID();
    const slug = this.uniqueViewSlug(slugify(input.slug ?? input.title), ownerId);
    const resolved = this.resolveViewMembers(input, context);
    const view: GraphView = {
      id,
      slug,
      title: input.title,
      rootNodeId: resolved.rootNodeId,
      query: input.query ?? null,
      summary: input.summary ?? null,
      layout: input.layout,
      includedNodeIds: resolved.nodeIds,
      includedEdgeIds: resolved.edgeIds,
      createdAt: now,
      updatedAt: now,
    };
    this.graphViews.set(view.id, view);
    this.viewOwnerIds.set(view.id, ownerId);
    this.viewSlugIndex.set(ownerSlugKey(ownerId, view.slug), view.id);
    this.recordEvent("create_view", view.id, context, now);
    return this.snapshotForView(view);
  }

  views(input: ListViewsInput = { limit: 25 }, context?: GraphOperationContext): GraphView[] {
    const query = input.query?.toLowerCase();
    return [...this.graphViews.values()]
      .filter((view) => this.isWritableOwner(this.viewOwnerIds.get(view.id), context))
      .filter((view) => {
        if (!query) return true;
        return `${view.title} ${view.summary ?? ""} ${view.query ?? ""}`.toLowerCase().includes(query);
      })
      .sort((left, right) => right.updatedAt.localeCompare(left.updatedAt))
      .slice(0, input.limit ?? 25);
  }

  readView(input: ReadViewInput, context?: GraphOperationContext): GraphViewSnapshot | null {
    const viewId = input.viewId ?? this.resolveSlugEntry(this.viewSlugIndex, input.slug, context, "write");
    if (!viewId) return null;
    if (!this.isWritableOwner(this.viewOwnerIds.get(viewId), context)) return null;
    const view = this.graphViews.get(viewId);
    return view ? this.snapshotForView(view) : null;
  }

  deleteView(input: DeleteViewInput, context?: GraphOperationContext): { deleted: boolean; view: GraphView | null } {
    const viewId = input.viewId ?? this.resolveSlugEntry(this.viewSlugIndex, input.slug, context, "write");
    if (!viewId) return { deleted: false, view: null };
    if (!this.isWritableOwner(this.viewOwnerIds.get(viewId), context)) return { deleted: false, view: null };
    const view = this.graphViews.get(viewId) ?? null;
    if (!view) return { deleted: false, view: null };
    const viewOwner = this.viewOwnerIds.get(view.id) ?? null;
    this.graphViews.delete(view.id);
    this.viewOwnerIds.delete(view.id);
    this.viewSlugIndex.delete(ownerSlugKey(viewOwner, view.slug));
    this.recordEvent("delete_view", view.id, context);
    return { deleted: true, view };
  }

  enqueueJob(input: EnqueueJobInput, context?: GraphOperationContext): GraphJob {
    if (input.dedupeKey) {
      const existing = [...this.graphJobs.values()].find((job) =>
        job.kind === input.kind &&
        job.dedupeKey === input.dedupeKey &&
        (job.status === "pending" || job.status === "running")
      );
      if (existing) return { ...existing, dedupeJoined: true };
    }

    const now = new Date().toISOString();
    const job: GraphJob = {
      id: randomUUID(),
      kind: input.kind,
      status: "pending",
      priority: input.priority,
      payload: input.payload,
      result: null,
      error: null,
      dedupeKey: input.dedupeKey ?? null,
      ownerId: ownerScope(context).ownerId,
      attempts: 0,
      createdAt: now,
      updatedAt: now,
      startedAt: null,
      finishedAt: null,
    };
    this.graphJobs.set(job.id, job);
    this.recordEvent("enqueue_job", job.id, context, now);
    return job;
  }

  jobs(input: ListJobsInput = { limit: 25 }, context?: GraphOperationContext): GraphJob[] {
    // Mirrors pgStore: a scoped caller lists only rows stamped with their
    // owner; global (null-owner) rows are operator work for unscoped readers.
    const scope = ownerScope(context);
    return [...this.graphJobs.values()]
      .filter((job) => !scope.scoped || job.ownerId === scope.ownerId)
      .filter((job) => !input.status || job.status === input.status)
      .filter((job) => !input.kind || job.kind === input.kind)
      .sort((left, right) => right.createdAt.localeCompare(left.createdAt))
      .slice(0, input.limit ?? 25);
  }

  async runJob(input: RunJobInput = {}, context?: GraphOperationContext): Promise<GraphJob | null> {
    // Claimable: pending, or failed with retries left whose quadratic backoff
    // (attempts^2 x 10s since last update) has elapsed. Dead jobs never run.
    const claimable = (candidate: GraphJob): boolean => {
      if (candidate.status === "pending") return true;
      if (candidate.status === "failed" && candidate.attempts < JOB_MAX_ATTEMPTS) {
        const backoffMs = Math.pow(candidate.attempts, 2) * 10_000;
        return Date.parse(candidate.updatedAt) + backoffMs <= Date.now();
      }
      return false;
    };
    const job = input.jobId
      ? this.graphJobs.get(input.jobId) ?? null
      : [...this.graphJobs.values()]
        .filter(claimable)
        .sort((left, right) => right.priority - left.priority || left.createdAt.localeCompare(right.createdAt))[0] ?? null;
    if (!job || !claimable(job)) return job;

    const startedAt = new Date().toISOString();
    const running: GraphJob = {
      ...job,
      status: "running",
      attempts: job.attempts + 1,
      updatedAt: startedAt,
      startedAt,
      error: null,
    };
    this.graphJobs.set(running.id, running);

    try {
      const result = await this.jobRunner(this.jobHost(), running);
      const finishedAt = new Date().toISOString();
      const succeeded: GraphJob = {
        ...running,
        status: "succeeded",
        result,
        updatedAt: finishedAt,
        finishedAt,
      };
      this.graphJobs.set(succeeded.id, succeeded);
      this.recordEvent("run_job", succeeded.id, context, finishedAt);
      const next = followUpRequest(succeeded);
      if (next) this.enqueueRequests([next], context);
      return succeeded;
    } catch (error) {
      const finishedAt = new Date().toISOString();
      const failed: GraphJob = {
        ...running,
        // Out of retries: dead-letter, never reclaimed.
        status: running.attempts >= JOB_MAX_ATTEMPTS ? "dead" : "failed",
        error: error instanceof Error ? error.message : "Unknown job error",
        updatedAt: finishedAt,
        finishedAt,
      };
      this.graphJobs.set(failed.id, failed);
      this.recordEvent("fail_job", failed.id, context, finishedAt);
      return failed;
    }
  }

  cleanupCandidates(context?: GraphOperationContext): CleanupCandidatesResult {
    const scope = ownerScope(context);
    const liveNodes = [...this.nodes.values()].filter(
      (node) => !this.deletedNodeIds.has(node.id) && this.isWritableOwner(this.nodeOwnerIds.get(node.id), context),
    );
    const liveNodeById = new Map(liveNodes.map((node) => [node.id, node]));
    const activeEdges = [...this.edges.values()].filter(
      (edge) =>
        edge.expiredAt === null
        && this.isWritableOwner(this.edgeOwnerIds.get(edge.id), context)
        && liveNodeById.has(edge.fromNodeId)
        && liveNodeById.has(edge.toNodeId),
    );

    const supersededMap = this.supersededBy(liveNodes.map((node) => node.id), context);
    const superseded: RawSupersededNote[] = [];
    for (const [nodeId, info] of supersededMap) {
      const node = liveNodeById.get(nodeId);
      if (!node) continue;
      superseded.push({
        nodeId: node.id,
        slug: node.slug,
        title: node.title,
        updatedAt: node.updatedAt,
        accessCount: node.accessCount,
        byTitle: info.byTitle,
      });
    }
    superseded.sort((left, right) => left.updatedAt.localeCompare(right.updatedAt));

    const duplicates: RawDuplicateNote[] = [];
    for (const [nodeId, flags] of this.reconcileFlags) {
      const node = liveNodeById.get(nodeId);
      if (!node) continue;
      for (const flag of flags) {
        if (flag.code !== "possible_duplicate") continue;
        const other = liveNodeById.get(flag.otherNodeId);
        if (!other) continue;
        duplicates.push({
          nodeId: node.id,
          slug: node.slug,
          title: node.title,
          updatedAt: node.updatedAt,
          accessCount: node.accessCount,
          otherTitle: other.title,
          source: "reconcile",
        });
        break;
      }
    }

    const byLowerTitle = new Map<string, GraphNode[]>();
    for (const node of liveNodes) {
      const key = node.title.toLowerCase();
      const bucket = byLowerTitle.get(key) ?? [];
      bucket.push(node);
      byLowerTitle.set(key, bucket);
    }
    for (const group of byLowerTitle.values()) {
      if (group.length < 2) continue;
      group.sort(
        (left, right) =>
          right.accessCount - left.accessCount
          || right.updatedAt.localeCompare(left.updatedAt)
          || right.id.localeCompare(left.id),
      );
      for (const dupe of group.slice(1)) {
        duplicates.push({
          nodeId: dupe.id,
          slug: dupe.slug,
          title: dupe.title,
          updatedAt: dupe.updatedAt,
          accessCount: dupe.accessCount,
          otherTitle: group[0]?.title ?? null,
          source: "title",
        });
      }
    }

    const degreeByNode = new Map<string, number>();
    for (const edge of activeEdges) {
      degreeByNode.set(edge.fromNodeId, (degreeByNode.get(edge.fromNodeId) ?? 0) + 1);
      degreeByNode.set(edge.toNodeId, (degreeByNode.get(edge.toNodeId) ?? 0) + 1);
    }
    const unused: RawUnusedNote[] = liveNodes
      .filter((node) => node.accessCount === 0)
      .map((node) => ({
        nodeId: node.id,
        slug: node.slug,
        title: node.title,
        updatedAt: node.updatedAt,
        accessCount: node.accessCount,
        degree: degreeByNode.get(node.id) ?? 0,
      }));

    const notes = assembleCleanupNoteCandidates({
      superseded,
      duplicates,
      unused,
      limit: CLEANUP_MAX_NOTES,
    });

    const unitToSource = new Map<string, string>();
    for (const unit of this.textUnits.values()) {
      unitToSource.set(unit.id, unit.sourceId);
    }
    const citingNodesBySource = new Map<string, Set<string>>();
    for (const annotation of this.annotations.values()) {
      if (!annotation.nodeId || !liveNodeById.has(annotation.nodeId)) continue;
      const sourceId = annotation.sourceId ?? (annotation.textUnitId ? unitToSource.get(annotation.textUnitId) ?? null : null);
      if (!sourceId) continue;
      let set = citingNodesBySource.get(sourceId);
      if (!set) {
        set = new Set<string>();
        citingNodesBySource.set(sourceId, set);
      }
      set.add(annotation.nodeId);
    }

    let importedBytes = 0;
    const scopedSources = [...this.sourceRows.values()]
      .filter((row) => !scope.scoped || this.sourceOwnerIds.get(row.id) === scope.ownerId)
      .map((row) => {
        const bytes = Buffer.byteLength(row.contentText, "utf8");
        importedBytes += bytes;
        return {
          sourceId: row.id,
          title: row.title,
          bytes,
          createdAt: row.createdAt,
          citedByCount: citingNodesBySource.get(row.id)?.size ?? 0,
        };
      })
      .sort((left, right) => right.bytes - left.bytes || left.createdAt.localeCompare(right.createdAt))
      .slice(0, CLEANUP_MAX_SOURCES);

    return {
      notes,
      sources: scopedSources,
      totals: {
        liveNotes: liveNodes.length,
        importedBytes,
      },
    };
  }

  deleteSources(sourceIds: string[], context?: GraphOperationContext): DeleteSourcesResult {
    const scope = ownerScope(context);
    const uniqueIds = [...new Set(sourceIds)];
    let deleted = 0;
    let freedBytes = 0;

    for (const sourceId of uniqueIds) {
      const source = this.sourceRows.get(sourceId);
      if (!source) continue;
      if (scope.scoped && this.sourceOwnerIds.get(sourceId) !== scope.ownerId) continue;

      const bytes = Buffer.byteLength(source.contentText, "utf8");
      const removedUnitIds = new Set<string>();
      for (const [unitId, unit] of this.textUnits) {
        if (unit.sourceId === sourceId) {
          removedUnitIds.add(unitId);
          this.textUnits.delete(unitId);
        }
      }
      for (const [chunkId, chunk] of this.textChunks) {
        if (chunk.sourceId === sourceId) this.textChunks.delete(chunkId);
      }
      for (const [annId, annotation] of this.annotations) {
        if (
          annotation.sourceId === sourceId
          || (annotation.textUnitId !== null && removedUnitIds.has(annotation.textUnitId))
        ) {
          this.annotations.delete(annId);
          this.annotationOwnerIds.delete(annId);
        }
      }
      this.sourceRows.delete(sourceId);
      this.sourceOwnerIds.delete(sourceId);
      this.sourceExternalIds.delete(sourceId);
      this.sourceSeq.delete(sourceId);
      this.recordEvent("delete_source", sourceId, context);
      deleted += 1;
      freedBytes += bytes;
    }

    if (deleted > 0) {
      this.enqueueRequests(maintenanceRequests({ lint: true }, ownerScope(context)), context);
    }
    return { deleted, freedBytes };
  }

  async purgeSpace(spaceId: string): Promise<{ storageUris: string[] }> {
    const storageUriSet = new Set<string>();
    const removedSourceIds = new Set<string>();
    for (const [sourceId, source] of this.sourceRows) {
      if (this.sourceOwnerIds.get(sourceId) === spaceId) {
        removedSourceIds.add(sourceId);
        if (source.storageUri) storageUriSet.add(source.storageUri);
      }
    }

    const removedNodeIds = new Set<string>();
    for (const [nodeId, owner] of this.nodeOwnerIds) {
      if (owner === spaceId) removedNodeIds.add(nodeId);
    }

    const removedUnitIds = new Set<string>();
    for (const [unitId, unit] of this.textUnits) {
      if (removedSourceIds.has(unit.sourceId)) {
        removedUnitIds.add(unitId);
        this.textUnits.delete(unitId);
      }
    }
    for (const [chunkId, chunk] of this.textChunks) {
      if (removedSourceIds.has(chunk.sourceId)) this.textChunks.delete(chunkId);
    }

    for (const [annId, annotation] of this.annotations) {
      if (
        this.annotationOwnerIds.get(annId) === spaceId
        || (annotation.nodeId !== null && removedNodeIds.has(annotation.nodeId))
        || (annotation.sourceId !== null && removedSourceIds.has(annotation.sourceId))
        || (annotation.textUnitId !== null && removedUnitIds.has(annotation.textUnitId))
      ) {
        this.annotations.delete(annId);
        this.annotationOwnerIds.delete(annId);
      }
    }

    for (const [edgeId, edge] of this.edges) {
      if (
        this.edgeOwnerIds.get(edgeId) === spaceId
        || removedNodeIds.has(edge.fromNodeId)
        || removedNodeIds.has(edge.toNodeId)
      ) {
        this.edges.delete(edgeId);
        this.edgeOwnerIds.delete(edgeId);
      }
    }

    for (const [revId, rev] of this.revisions) {
      if (removedNodeIds.has(rev.nodeId)) this.revisions.delete(revId);
    }

    for (const [nodeId, flags] of this.reconcileFlags) {
      if (removedNodeIds.has(nodeId)) {
        this.reconcileFlags.delete(nodeId);
      } else {
        const remaining = flags.filter((flag) => !removedNodeIds.has(flag.otherNodeId));
        if (remaining.length === 0) this.reconcileFlags.delete(nodeId);
        else if (remaining.length !== flags.length) this.reconcileFlags.set(nodeId, remaining);
      }
    }

    for (const nodeId of removedNodeIds) {
      const node = this.nodes.get(nodeId);
      if (node) this.slugIndex.delete(ownerSlugKey(spaceId, node.slug));
      this.nodes.delete(nodeId);
      this.nodeOwnerIds.delete(nodeId);
      this.deletedNodeIds.delete(nodeId);
    }

    for (const sourceId of removedSourceIds) {
      this.sourceRows.delete(sourceId);
      this.sourceOwnerIds.delete(sourceId);
      this.sourceExternalIds.delete(sourceId);
      this.sourceSeq.delete(sourceId);
    }

    for (const [viewId, view] of this.graphViews) {
      if (this.viewOwnerIds.get(viewId) === spaceId) {
        this.graphViews.delete(viewId);
        this.viewOwnerIds.delete(viewId);
        this.viewSlugIndex.delete(ownerSlugKey(spaceId, view.slug));
      }
    }

    const survivingEvents: GraphEvent[] = [];
    for (const event of this.eventLog) {
      if (this.eventOwnerIds.get(event.id) === spaceId) {
        this.eventOwnerIds.delete(event.id);
      } else {
        survivingEvents.push(event);
      }
    }
    this.eventLog.length = 0;
    for (const event of survivingEvents) this.eventLog.push(event);

    for (const [jobId, job] of this.graphJobs) {
      if (job.ownerId === spaceId) this.graphJobs.delete(jobId);
    }

    return { storageUris: [...storageUriSet] };
  }

  health(): { ok: true } {
    return { ok: true };
  }

  /**
   * One trace per job. Background LLM work — the reconcile judge, an embedding
   * batch — would otherwise arrive in Langfuse as orphan generations with no
   * idea which job asked for them or how long the job itself took. The owner
   * rides along so a cost view can be read per account, and the kind becomes
   * the trace name so one job type can be compared with itself over time.
   */
  private jobHost(): JobHost {
    return {
      store: this,
      reconcileJudge: this.reconcileJudge,
      ...(this.reconcileJudgeBudget !== undefined ? { reconcileJudgeBudget: this.reconcileJudgeBudget } : {}),
      ...(this.embeddingJobLimit !== undefined ? { embeddingJobLimit: this.embeddingJobLimit } : {}),
      dreamModel: this.dreamModel,
      prune: async () => ({ jobs: this.pruneTerminalJobs(), events: this.pruneEvents() }),
      // No embedding backfill here: report what is missing and that it was skipped.
      refreshEmbeddings: async (owner) => ({
        provider: "none",
        model: this.embeddings?.model ?? "unconfigured",
        status: "skipped_no_embedding_provider",
        ownerId: owner,
        chunkedSources: 0,
        missing: { nodeRevisions: this.nodes.size, textChunks: this.textChunks.size },
      }),
    };
  }

  private enqueueRequests(requests: JobRequest[], context: GraphOperationContext | undefined): void {
    for (const request of requests) {
      if (request.throttleSeconds > 0 && this.succeededWithin(request.kind, request.dedupeKey, request.throttleSeconds)) continue;
      const { throttleSeconds: _throttle, ...input } = request;
      this.enqueueJob(input, context);
    }
  }

  private succeededWithin(kind: GraphJob["kind"], dedupeKey: string, seconds: number): boolean {
    const floor = Date.now() - seconds * 1000;
    return [...this.graphJobs.values()].some((job) =>
      job.kind === kind &&
      job.dedupeKey === dedupeKey &&
      job.status === "succeeded" &&
      Date.parse(job.finishedAt ?? job.updatedAt) > floor
    );
  }

  /** Drop terminal jobs past the retention window; open rows are never touched. */
  private pruneTerminalJobs(): number {
    const floor = Date.now() - TERMINAL_JOB_RETENTION_DAYS * 86_400_000;
    let pruned = 0;
    for (const [id, job] of this.graphJobs) {
      const terminal = job.status === "succeeded" || job.status === "failed" || job.status === "cancelled" || job.status === "dead";
      if (!terminal || Date.parse(job.finishedAt ?? job.updatedAt) >= floor) continue;
      this.graphJobs.delete(id);
      pruned += 1;
    }
    return pruned;
  }

  /**
   * Drop audit events past the retention horizon, oldest first, at most
   * eventPruneMaxRows() per run; see pgStore.pruneEvents for the rationale.
   * The memory log dies with the process, but the driver has to agree with
   * Postgres on which events a lint removes and what it reports.
   */
  private pruneEvents(): number {
    const days = eventRetentionDays();
    if (days <= 0) return 0;
    const floor = Date.now() - days * 86_400_000;
    const expired = this.eventLog
      .filter((event) => Date.parse(event.createdAt) < floor)
      .sort(compareEventsAsc)
      .slice(0, eventPruneMaxRows());
    if (expired.length === 0) return 0;
    const doomed = new Set(expired.map((event) => event.id));
    for (const id of doomed) this.eventOwnerIds.delete(id);
    // Rewritten in place: the log is the array itself, never a reference the
    // store swaps out, and a spread of the survivors would be argument-count
    // bound on a long log.
    const survivors = this.eventLog.filter((event) => !doomed.has(event.id));
    this.eventLog.length = 0;
    for (const event of survivors) this.eventLog.push(event);
    return expired.length;
  }

  private uniqueSlug(baseSlug: string, ownerId: string | null): string {
    let slug = baseSlug || "untitled";
    let counter = 2;
    while (this.slugIndex.has(ownerSlugKey(ownerId, slug))) {
      slug = `${baseSlug}-${counter}`;
      counter += 1;
    }
    return slug;
  }

  private uniqueViewSlug(baseSlug: string, ownerId: string | null): string {
    let slug = baseSlug || "view";
    let counter = 2;
    while (this.viewSlugIndex.has(ownerSlugKey(ownerId, slug))) {
      slug = `${baseSlug}-${counter}`;
      counter += 1;
    }
    return slug;
  }

  private nodeIdForSlug(slug: string | undefined, context?: GraphOperationContext): string | undefined {
    const nodeId = this.resolveSlugEntry(this.slugIndex, slug, context, "read");
    return nodeId && !this.deletedNodeIds.has(nodeId) ? nodeId : undefined;
  }

  private resolveViewMembers(
    input: CreateViewInput,
    context?: GraphOperationContext,
  ): { rootNodeId: string | null; nodeIds: string[]; edgeIds: string[] } {
    const rootNodeId = input.rootNodeId ?? this.nodeIdForSlug(input.rootSlug, context) ?? null;
    if (
      (input.rootNodeId || input.rootSlug)
      && (
        !rootNodeId
        || !this.nodes.has(rootNodeId)
        || this.deletedNodeIds.has(rootNodeId)
        || !this.isReadableOwner(this.nodeOwnerIds.get(rootNodeId), context)
      )
    ) {
      throw new Error("View root node could not be resolved.");
    }

    if (input.includedNodeIds?.length) {
      const nodeIds = input.includedNodeIds.filter(
        (nodeId) =>
          this.nodes.has(nodeId)
          && !this.deletedNodeIds.has(nodeId)
          && this.isReadableOwner(this.nodeOwnerIds.get(nodeId), context),
      );
      const nodeSet = new Set(nodeIds);
      const edgeIds = (input.includedEdgeIds?.length ? input.includedEdgeIds : [...this.edges.keys()])
        .filter((edgeId) => {
          const edge = this.edges.get(edgeId);
          return (
            edge
            && this.isReadableOwner(this.edgeOwnerIds.get(edgeId), context)
            && nodeSet.has(edge.fromNodeId)
            && nodeSet.has(edge.toNodeId)
          );
        });
      return { rootNodeId, nodeIds, edgeIds };
    }

    if (rootNodeId) {
      const neighborhood = this.neighborhood({
        nodeId: rootNodeId,
        depth: input.depth,
        predicates: input.predicates,
      }, context);
      if (neighborhood.nodes.length === 0) {
        throw new Error("View root node could not be resolved.");
      }
      return {
        rootNodeId,
        nodeIds: neighborhood.nodes.map((node) => node.id),
        edgeIds: neighborhood.edges.map((edge) => edge.id),
      };
    }

    if (input.query) {
      const search = this.lexicalSearch({ query: input.query, includeTextUnits: false, mode: "hybrid", limit: 50 }, context);
      const nodeIds = search.nodes.map((node) => node.id);
      const nodeSet = new Set(nodeIds);
      const edgeIds = [...this.edges.values()]
        .filter(
          (edge) =>
            edge.expiredAt === null
            && this.isReadableOwner(this.edgeOwnerIds.get(edge.id), context)
            && nodeSet.has(edge.fromNodeId)
            && nodeSet.has(edge.toNodeId),
        )
        .map((edge) => edge.id);
      return { rootNodeId: null, nodeIds, edgeIds };
    }

    return { rootNodeId: null, nodeIds: [], edgeIds: [] };
  }

  private snapshotForView(view: GraphView): GraphViewSnapshot {
    const nodeSet = new Set(view.includedNodeIds);
    const edgeSet = new Set(view.includedEdgeIds);
    const nodes = view.includedNodeIds.flatMap((nodeId) => {
      const node = this.nodes.get(nodeId);
      return node && !this.deletedNodeIds.has(nodeId) ? [node] : [];
    });
    const edges = [...this.edges.values()]
      .filter((edge) =>
        edge.expiredAt === null &&
        edgeSet.has(edge.id) &&
        nodeSet.has(edge.fromNodeId) &&
        nodeSet.has(edge.toNodeId)
      )
      .sort((left, right) => `${left.predicate}:${left.id}`.localeCompare(`${right.predicate}:${right.id}`));
    return { ...view, nodes, edges };
  }

  private recordEvent(action: string, entityId: string, context?: GraphOperationContext, createdAt?: string): void {
    const id = randomUUID();
    this.eventOwnerIds.set(id, ownerScope(context).ownerId);
    this.eventLog.push({
      id,
      action,
      entityTable: entityTableForAction(action),
      entityId,
      actorId: context?.actorId ?? null,
      actorHandle: context?.actorId ?? null,
      interfaceId: context?.interfaceId ?? null,
      requestId: context?.requestId ?? null,
      createdAt: createdAt ?? new Date().toISOString(),
    });
  }

  private seed(): void {
    const seedContext: GraphOperationContext = { ownerId: SEED_OWNER };
    const { textUnits } = this.ingest(
      {
        title: "Initial Trove architecture note",
        kind: "agent_note",
        contentText: [
          "# Trove",
          "",
          "Trove is an evidence-backed information graph for agent-maintained memory.",
          "",
          "Markdown, mind maps, dashboards, and agent context packs are projections over the same source-of-truth graph.",
        ].join("\n"),
        metadata: {},
      },
      seedContext,
    );

    const firstUnit = textUnits[0];
    const root = this.capture(
      {
        title: "Trove",
        type: "project",
        summary: "Hosted evidence graph for Scribe-style memory.",
        content: "Canonical storage separates raw sources, addressable text units, semantic graph atoms, and projections.",
        evidence: firstUnit ? [{ textUnitId: firstUnit.id, selector: {} }] : [],
        links: [],
      },
      seedContext,
    );

    this.recordEvent("seed", root.id, { actorId: "local-dev", interfaceId: "memory-seed", ownerId: SEED_OWNER });
  }
}

const SEED_OWNER = "__trove_seed__";

function ownerSlugKey(ownerId: string | null, slug: string): string {
  return `${ownerId ?? ""}\0${slug}`;
}

function compareEventsAsc(left: GraphEvent, right: GraphEvent): number {
  return left.createdAt.localeCompare(right.createdAt) || left.id.localeCompare(right.id);
}

function compareEventToCursor(event: GraphEvent, cursor: { createdAt: string; id: string }): number {
  return event.createdAt.localeCompare(cursor.createdAt) || event.id.localeCompare(cursor.id);
}

function edgeVisible(edge: GraphEdge, asOf: string | undefined, includeExpired: boolean): boolean {
  if (includeExpired) return true;
  if (asOf) {
    return edge.recordedAt <= asOf && (edge.expiredAt === null || edge.expiredAt > asOf);
  }
  return edge.expiredAt === null;
}

/**
 * Does the edge's non-empty [validFrom, validUntil) still cover [t, infinity)?
 * Mirrors `tstzrange(valid_from, valid_until, '[)') && tstzrange(t, null, '[)')`.
 */
function intervalCovers(edge: GraphEdge, t: string): boolean {
  if (edge.validFrom === null) return false;
  if (edge.validUntil === null) return true;
  return edge.validUntil > edge.validFrom && edge.validUntil > t;
}

/** Where a closing edge's validity ends by default: now, or validFrom when that is later (an empty interval). */
function closeAt(edge: GraphEdge, now: string): string {
  return edge.validFrom !== null && edge.validFrom > now ? edge.validFrom : now;
}

/** Valid-time edge filter, mirroring `valid_from <= t and (valid_until is null or valid_until > t)`. */
function edgeValidAt(edge: GraphEdge, validAt: string): boolean {
  if (edge.validFrom === null || edge.validFrom > validAt) return false;
  if (edge.validUntil !== null && edge.validUntil <= validAt) return false;
  return true;
}

function hasLexicalSignal(query: string): boolean {
  // contentTerms, NOT retrievalQueryTerms: the latter falls back to the original
  // string when every token is a stop word, which would let "the" through the
  // gate and reinstate the substring-noise behavior F6/R7 exist to prevent.
  return contentTerms(query).length > 0;
}

/**
 * Content terms of a DOCUMENT, using the same vocabulary as the query side.
 *
 * Both sides must strip the same words. `tokenOverlap` is |query ∩ text| /
 * |query|, so a term that survives query normalization but is stripped from
 * every document can never match while still inflating the denominator — which
 * is what happened when this used a second, older stop-word list: "not"/"with"
 * survived `retrievalQueryTerms` but were dropped here, capping a perfect
 * negation match at 0.5.
 */
function tokenSet(text: string): Set<string> {
  return new Set(contentTerms(text));
}

/** |query ∩ text| / |query| — coverage of the query terms. */
function tokenOverlap(queryTokens: Set<string>, textTokens: Set<string>): number {
  if (queryTokens.size === 0) return 0;
  let shared = 0;
  for (const token of queryTokens) {
    if (textTokens.has(token)) shared += 1;
  }
  return shared / queryTokens.size;
}

function normalizeTitleForSimilarity(title: string): string {
  return title.trim().toLowerCase().replace(/\s+/g, " ");
}

function jaccardSimilarity(left: Set<string>, right: Set<string>): number {
  if (left.size === 0 || right.size === 0) return 0;
  let shared = 0;
  for (const token of left) {
    if (right.has(token)) shared += 1;
  }
  return shared / (left.size + right.size - shared);
}


// Semantic hits farther than this cosine distance are noise. Input wins, then
// the env override, then the default.

function entityTableForAction(action: string): string {
  if (action === "ingest" || action === "delete_source") return "source";
  if (action === "link" || action === "invalidate_edge") return "edge";
  if (action === "annotate") return "annotation";
  if (action === "create_view" || action === "delete_view") return "graph_view";
  if (action === "enqueue_job" || action === "run_job" || action === "fail_job") return "graph_job";
  return "node";
}
