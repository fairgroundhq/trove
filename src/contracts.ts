import { z } from "zod";

export const nodeTypeSchema = z.enum([
  "entity",
  "project",
  "pattern",
  "domain",
  "person",
  "infrastructure",
  "claim",
  "decision",
  "task",
  "question",
  "community",
  "view",
]);

export const sourceKindSchema = z.enum([
  "markdown_page",
  "url",
  "file",
  "paste",
  "email",
  "slack",
  "screenshot",
  "transcript",
  "agent_note",
  "image",
  "pdf",
  "audio",
]);

export const motivationSchema = z.enum([
  "mentions",
  "supports",
  "contradicts",
  "supersedes",
  "summarizes",
  "asks",
  "todo",
  "important_quote",
]);


function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** The most values one `anyOf` may list, and the most alternatives a filter may expand to. */
export const MAX_ANY_OF_VALUES = 50;
export const MAX_FILTER_ALTERNATIVES = 200;

export function isAnyOfOperator(value: unknown): value is { anyOf: unknown[] } {
  return isPlainObject(value)
    && Object.keys(value).length === 1
    && Array.isArray((value as { anyOf?: unknown }).anyOf);
}

/**
 * Why a metadata filter is refused, or null when it is valid. A key whose value
 * is `{ anyOf: [...] }` is the any-of operator; any other object key that starts
 * with `$` is an operator Trove doesn't know, refused rather than silently
 * matching nothing.
 */
export function metadataFilterProblem(filter: Record<string, unknown> | undefined): string | null {
  if (!filter) return null;
  let alternatives = 1;
  for (const [key, value] of Object.entries(filter)) {
    if (isAnyOfOperator(value)) {
      if (value.anyOf.length === 0) return `anyOf on "${key}" lists no values.`;
      if (value.anyOf.length > MAX_ANY_OF_VALUES) return `anyOf on "${key}" lists more than ${MAX_ANY_OF_VALUES} values.`;
      alternatives *= value.anyOf.length * 2;
      if (alternatives > MAX_FILTER_ALTERNATIVES) return "This filter combines too many anyOf values.";
      continue;
    }
    if (isPlainObject(value) && Object.keys(value).some((k) => k.startsWith("$") || k === "anyOf")) {
      return `Unknown filter operator on "${key}". The only operator is { "anyOf": [...] }.`;
    }
  }
  return null;
}

export const metadataFilterSchema = z.record(z.string(), z.unknown()).superRefine((filter, ctx) => {
  const problem = metadataFilterProblem(filter);
  if (problem) ctx.addIssue({ code: "custom", message: problem });
});

export const graphSourceSchema = z.object({
  id: z.string().uuid(),
  kind: sourceKindSchema,
  title: z.string().min(1),
  uri: z.string().nullable(),
  contentSha256: z.string().min(1),
  createdAt: z.string(),
  storageUri: z.string().nullable().optional(),
  mimeType: z.string().nullable().optional(),
  byteSize: z.number().int().min(0).nullable().optional(),
  metadata: z.record(z.string(), z.unknown()).optional(),
});

export const graphSourceSummarySchema = z.object({
  id: z.string().uuid(),
  kind: sourceKindSchema,
  title: z.string().min(1),
  uri: z.string().nullable(),
  mimeType: z.string().nullable().optional(),
  byteSize: z.number().int().min(0).nullable().optional(),
  storageUri: z.string().nullable().optional(),
  metadata: z.record(z.string(), z.unknown()),
});

export const textUnitSchema = z.object({
  id: z.string().uuid(),
  sourceId: z.string().uuid(),
  ordinal: z.number().int().min(0),
  sectionPath: z.array(z.string()),
  charStart: z.number().int().min(0),
  charEnd: z.number().int().min(0),
  text: z.string(),
  contentSha256: z.string().min(1),
});

export const graphNodeSchema = z.object({
  id: z.string().uuid(),
  type: nodeTypeSchema,
  slug: z.string().min(1),
  title: z.string().min(1),
  summary: z.string().nullable(),
  content: z.string().nullable(),
  revisionId: z.string().uuid(),
  updatedAt: z.string(),
  accessCount: z.number().int().min(0),
  lastAccessedAt: z.string().nullable(),
  metadata: z.record(z.string(), z.unknown()).optional(),
});

// Why an edge stopped being believed. Exactly one of these is recorded
// whenever expiredAt is set, and none while the edge is active:
// - superseded: replaced through link({ supersedesEdgeId }); invalidatedBy
//   names the successor.
// - invalidated: retired directly via invalidateEdge / forget.
// - tombstoned: an endpoint node was tombstoned.
export const edgeInvalidationReasonSchema = z.enum(["superseded", "invalidated", "tombstoned"]);

export const graphEdgeSchema = z.object({
  id: z.string().uuid(),
  fromNodeId: z.string().uuid(),
  toNodeId: z.string().uuid(),
  predicate: z.string().min(1),
  weight: z.number(),
  recordedAt: z.string(),
  // World time. The stores never write null (valid_from is not null since
  // migration 014); the type stays nullable for clients holding older exports.
  validFrom: z.string().nullable(),
  validUntil: z.string().nullable(),
  expiredAt: z.string().nullable(),
  invalidatedBy: z.string().uuid().nullable(),
  invalidationReason: edgeInvalidationReasonSchema.nullable(),
});

export const graphAnnotationSchema = z.object({
  id: z.string().uuid(),
  motivation: motivationSchema,
  sourceId: z.string().uuid().nullable(),
  textUnitId: z.string().uuid().nullable(),
  nodeId: z.string().uuid().nullable(),
  body: z.record(z.string(), z.unknown()),
  selector: z.record(z.string(), z.unknown()),
  createdAt: z.string(),
});

export const searchInputSchema = z.object({
  query: z.string().min(1),
  types: z.array(nodeTypeSchema).optional(),
  includeTextUnits: z.boolean().default(true),
  mode: z.enum(["lexical", "semantic", "hybrid"]).default("hybrid"),
  limit: z.number().int().min(1).max(50).default(10),
  // Cosine-distance ceiling for semantic hits (0..2). Default effective 0.55.
  maxSemanticDistance: z.number().min(0).max(2).optional(),
  metadata: metadataFilterSchema.optional(),
});

export const readInputSchema = z.object({
  nodeId: z.string().uuid().optional(),
  slug: z.string().min(1).optional(),
  asOf: z.iso.datetime().optional(),
}).refine((value) => value.nodeId || value.slug, {
  message: "Provide nodeId or slug.",
});

export const neighborhoodInputSchema = z.object({
  nodeId: z.string().uuid(),
  depth: z.number().int().min(1).max(3).default(1),
  predicates: z.array(z.string().min(1)).optional(),
  asOf: z.string().optional(),
  includeExpired: z.boolean().default(false),
  maxNodes: z.number().int().min(1).max(500).default(100),
  // Valid-time filter: edges qualify when valid_from <= t and (valid_until is null or valid_until > t).
  validAt: z.iso.datetime().optional(),
});

export const linkInputSchema = z.object({
  fromNodeId: z.string().uuid().optional(),
  fromSlug: z.string().min(1).optional(),
  toNodeId: z.string().uuid().optional(),
  toSlug: z.string().min(1).optional(),
  predicate: z.string().min(1).default("relates_to"),
  weight: z.number().positive().default(1),
  validFrom: z.string().optional(),
  supersedesEdgeId: z.string().uuid().optional(),
}).refine((value) => value.fromNodeId || value.fromSlug, {
  message: "Link must include fromNodeId or fromSlug.",
}).refine((value) => value.toNodeId || value.toSlug, {
  message: "Link must include toNodeId or toSlug.",
});

export const readSourceInputSchema = z.object({
  sourceId: z.string().uuid(),
});

/** POST /v1/sources/list: every source in the graph, oldest first, a page at a time, without its text. */
export const listSourcesInputSchema = z.object({
  metadata: metadataFilterSchema.optional(),
  limit: z.number().int().min(1).max(200).default(100),
  /** The previous page's nextCursor; leave it out for the first page. */
  cursor: z.string().min(1).max(512).optional(),
});

export const readDocumentInputSchema = z.object({
  uri: z.string().min(1),
});

export const invalidateEdgeInputSchema = z.object({
  edgeId: z.string().uuid(),
  validUntil: z.string().optional(),
});

export const grepInputSchema = z.object({
  pattern: z.string().min(1),
  scope: z.enum(["nodes", "sources", "all"]).default("all"),
  caseSensitive: z.boolean().default(false),
  limit: z.number().int().min(1).max(100).default(20),
  metadata: metadataFilterSchema.optional(),
});

export const recallInputSchema = z.object({
  query: z.string().min(1),
  // Default high enough to pack full Scribe-style runbook pages on hop-0 matches.
  // Latency is acceptable on hobby hosting; accuracy is the goal.
  tokenBudget: z.number().int().min(100).max(32000).default(8000),
  types: z.array(nodeTypeSchema).optional(),
  depth: z.number().int().min(0).max(2).default(1),
  // recall answers from present belief only. It once accepted asOf and passed
  // it to the neighbourhood expansion alone, so search, supersession marks,
  // and evidence stayed current while edge visibility went back in time: a
  // pack that looked coherent and was not. Time travel lives on read (fact
  // snapshots) and neighborhood (edge history). z.object strips unknown keys,
  // so an old client sending asOf would otherwise get a silent present-day
  // pack; declaring it as never rejects it by name with a pointer instead.
  asOf: z
    .never({ error: "asOf is not supported on recall; use read (fact snapshots) or neighborhood (edge history) for time travel." })
    .optional()
    .describe("Not supported: recall answers from present belief. Use read or neighborhood for asOf."),
  includeEvidence: z.boolean().default(true),
  // Cosine-distance ceiling for semantic seed hits (0..2). See searchInputSchema.
  maxSemanticDistance: z.number().min(0).max(2).optional(),
  // Bodies travel once, in `context`. true restores the older shape where each
  // atom also carries its packed body and each evidence span its text; the
  // budget still covers the whole response, so a bodies pack holds less.
  bodies: z.boolean().default(false)
    .describe("Also put each atom's packed body in atoms[].node and each evidence span's text in evidence[]. Default false: bodies are in context only, and the whole response fits tokenBudget either way."),
  metadata: metadataFilterSchema.optional(),
});

export const graphChatHistoryMessageSchema = z.object({
  role: z.enum(["user", "assistant"]),
  content: z.string().trim().min(1).max(4000),
});

/**
 * A graph-chat turn (src/graphChat.ts): one question, answered from one recall
 * whose traversal is streamed as it happens, with optional prior conversation
 * turns for follow-up continuity.
 *
 * Deliberately NOT recallInputSchema. The defaults differ because the audience
 * does: this pack is read by a cheap model and shown beside the graph, so 4k
 * tokens is the right size where an agent's recall wants 8k, and the ceiling is
 * half recall's so a browser cannot ask the graph for a 32k pack. The question
 * and history get explicit length caps for the same reason — they reach an LLM
 * prompt.
 */
export const graphChatInputSchema = z.object({
  query: z.string().min(1).max(2000),
  tokenBudget: z.number().int().min(100).max(16000).default(4000),
  depth: z.number().int().min(0).max(2).default(1),
  history: z.array(graphChatHistoryMessageSchema).max(20).default([]),
  metadata: metadataFilterSchema.optional(),
});

/** Where a note belongs. The tool text, the refusal and the eval all read this one sentence. */
export const SPACE_RULES =
  "team: the company's shared work, useful to a teammate who has never met this person: a company repo, service, customer, incident, decision or process. mine: this person's own things: preferences, instructions to their assistants, their machine setup and tooling, personal projects, session handoffs, drafts, opinions about people, unconfirmed theories. Unsure whether a teammate needs it: mine, because sharing later is easy and a leak cannot be undone. Credentials never go in team.";

/** Which space a write lands in. Required while a team is active; with no team the only space is mine. */
export const writeSpaceSchema = z.enum(["mine", "team"]).describe(`Where this is saved. ${SPACE_RULES} Required when a team is active.`);

export const ingestInputSchema = z.object({
  kind: sourceKindSchema,
  title: z.string().min(1),
  uri: z.string().optional(),
  contentText: z.string().min(1),
  metadata: z.record(z.string(), z.unknown()).default({}),
  space: writeSpaceSchema.optional(),
  storageUri: z.string().min(1).optional(),
  mimeType: z.string().min(1).optional(),
  byteSize: z.number().int().min(0).optional(),
  idempotencyKey: z.string().trim().min(1).max(128).optional().describe(
    "Optional caller-supplied idempotency key so retries replay the original ingest result safely.",
  ),
});

/** PUT /v1/sources/:externalId: an ingest under the caller's own id. */
export const upsertSourceInputSchema = ingestInputSchema;

export const evidenceRefSchema = z.object({
  sourceId: z.string().uuid().optional(),
  textUnitId: z.string().uuid().optional(),
  selector: z.record(z.string(), z.unknown()).default({}),
}).refine((value) => value.sourceId || value.textUnitId, {
  message: "Evidence must reference a source or text unit.",
});

/**
 * remember's evidence form: everything evidenceRefSchema allows, PLUS citing
 * by quote — { quote: "the span's own words" }, resolved to a text unit by the
 * store (exact substring first, then term containment). This is the form LLMs
 * are actually good at: quoting text they were served beats echoing a UUID
 * they were served (backlog #9). capture keeps the UUID-only schema — its
 * callers (imports, scripts) hold real ids.
 */
export const quoteEvidenceRefSchema = z.object({
  sourceId: z.string().uuid().optional(),
  textUnitId: z.string().uuid().optional(),
  quote: z.string().min(1).optional(),
  selector: z.record(z.string(), z.unknown()).default({}),
}).refine((value) => value.sourceId || value.textUnitId || value.quote, {
  message: "Evidence must reference a source, a text unit, or quote span text.",
});

export const captureLinkSchema = z.object({
  toSlug: z.string().min(1),
  predicate: z.string().min(1).default("relates_to"),
});

export const captureInputSchema = z.object({
  title: z.string().min(1),
  type: nodeTypeSchema.default("claim"),
  summary: z.string().min(1),
  content: z.string().optional(),
  evidence: z.array(evidenceRefSchema).default([]),
  links: z.array(captureLinkSchema).default([]),
  metadata: z.record(z.string(), z.unknown()).optional(),
});

export const rememberInputSchema = z.object({
  title: z.string().min(1),
  type: nodeTypeSchema.default("claim"),
  summary: z.string().min(1),
  content: z.string().optional(),
  evidence: z.array(quoteEvidenceRefSchema).default([]),
  links: z.array(z.object({
    toSlug: z.string().min(1),
    predicate: z.string().min(1).default("relates_to"),
  })).default([]),
  nodeId: z.string().uuid().optional(),
  slug: z.string().min(1).optional(),
  space: writeSpaceSchema.optional(),
  inferred: z.boolean().optional().describe(
    "Set true when saving an explicit ungrounded synthesis or agent inference without a source citation.",
  ),
  kind: z.string().trim().min(1).max(64).optional().describe(
    "Optional domain subtype registered in workspace policy (persisted in node metadata.kind).",
  ),
  metadata: z.record(z.string(), z.unknown()).optional(),
  idempotencyKey: z.string().trim().min(1).max(128).optional().describe(
    "Optional caller-supplied idempotency key so retries replay the original write result safely.",
  ),
});

export const forgetInputSchema = z.object({
  edgeIds: z.array(z.string().uuid()).optional(),
  nodeIds: z.array(z.string().uuid()).optional(),
  slugs: z.array(z.string().min(1)).optional(),
  query: z.string().min(1).optional(),
  dryRun: z.boolean().optional(),
  validUntil: z.string().optional(),
  restore: z.boolean().optional(),
}).refine((value) => !value.restore || (value.nodeIds?.length ?? 0) > 0, {
  message: "restore takes nodeIds.",
}).refine(
  (value) =>
    (value.edgeIds && value.edgeIds.length > 0) ||
    (value.nodeIds && value.nodeIds.length > 0) ||
    (value.slugs && value.slugs.length > 0) ||
    value.query,
  {
    message: "Provide edgeIds, nodeIds, slugs, or a query.",
  },
);

export const shareInputSchema = z.object({
  nodeIds: z.array(z.string().uuid()).optional(),
  slugs: z.array(z.string().min(1)).optional(),
  keepPrivate: z.boolean().optional(),
}).refine((value) => (value.nodeIds?.length ?? 0) + (value.slugs?.length ?? 0) > 0, {
  message: "Provide nodeIds or slugs.",
});

export const shareableInputSchema = z.object({
  limit: z.number().int().min(1).max(200).optional(),
  offset: z.number().int().min(0).optional(),
});

export const readAnyInputSchema = z.object({
  id: z.string().uuid().optional(),
  slug: z.string().min(1).optional(),
  asOf: z.iso.datetime().optional(),
}).refine((value) => value.id || value.slug, {
  message: "Provide id or slug.",
});

export const annotateInputSchema = z.object({
  motivation: motivationSchema,
  sourceId: z.string().uuid().optional(),
  textUnitId: z.string().uuid().optional(),
  nodeId: z.string().uuid().optional(),
  body: z.record(z.string(), z.unknown()).default({}),
  selector: z.record(z.string(), z.unknown()).default({}),
}).refine((value) => value.sourceId || value.textUnitId, {
  message: "Annotation must target a source or text unit.",
}).refine((value) => value.nodeId || Object.keys(value.body).length > 0, {
  message: "Annotation must link to a node or include a body.",
});

export const updateInputSchema = z.object({
  nodeId: z.string().uuid(),
  baseRevisionId: z.string().uuid(),
  title: z.string().min(1).optional(),
  summary: z.string().min(1).optional(),
  content: z.string().min(1).optional(),
  slug: z.string().min(1).optional(),
  metadata: z.record(z.string(), z.unknown()).optional(),
  // Evidence and links attach inside the same transaction as the revision,
  // exactly as capture does, so a revise-with-citations lands whole or not
  // at all. A missing link target is skipped (capture parity); an evidence ref
  // that does not resolve aborts the write.
  evidence: z.array(evidenceRefSchema).optional(),
  links: z.array(captureLinkSchema).optional(),
});

export const projectInputSchema = z.object({
  nodeId: z.string().uuid(),
  format: z.enum(["markdown", "mind_map", "agent_context"]),
  depth: z.number().int().min(0).max(3).default(1),
});

export const graphViewSchema = z.object({
  id: z.string().uuid(),
  slug: z.string().min(1),
  title: z.string().min(1),
  rootNodeId: z.string().uuid().nullable(),
  query: z.string().nullable(),
  summary: z.string().nullable(),
  layout: z.record(z.string(), z.unknown()),
  includedNodeIds: z.array(z.string().uuid()),
  includedEdgeIds: z.array(z.string().uuid()),
  createdAt: z.string(),
  updatedAt: z.string(),
});

export const createViewInputSchema = z.object({
  title: z.string().min(1),
  slug: z.string().min(1).optional(),
  rootNodeId: z.string().uuid().optional(),
  rootSlug: z.string().min(1).optional(),
  query: z.string().min(1).optional(),
  summary: z.string().optional(),
  depth: z.number().int().min(0).max(3).default(1),
  predicates: z.array(z.string().min(1)).optional(),
  layout: z.record(z.string(), z.unknown()).default({}),
  includedNodeIds: z.array(z.string().uuid()).optional(),
  includedEdgeIds: z.array(z.string().uuid()).optional(),
}).refine((value) => value.rootNodeId || value.rootSlug || value.query || value.includedNodeIds?.length, {
  message: "View must include rootNodeId, rootSlug, query, or includedNodeIds.",
});

export const listViewsInputSchema = z.object({
  query: z.string().min(1).optional(),
  limit: z.number().int().min(1).max(100).default(25),
}).default({ limit: 25 });

export const readViewInputSchema = z.object({
  viewId: z.string().uuid().optional(),
  slug: z.string().min(1).optional(),
}).refine((value) => value.viewId || value.slug, {
  message: "Provide viewId or slug.",
});

export const deleteViewInputSchema = z.object({
  viewId: z.string().uuid().optional(),
  slug: z.string().min(1).optional(),
}).refine((value) => value.viewId || value.slug, {
  message: "Provide viewId or slug.",
});

export const graphJobKindSchema = z.enum([
  "lint_graph",
  "refresh_embeddings",
  "reconcile_node",
  "recall_self_test",
  "dream",
]);

export const graphJobStatusSchema = z.enum([
  "pending",
  "running",
  "succeeded",
  "failed",
  "dead",
  "cancelled",
]);

export const enqueueJobInputSchema = z.object({
  kind: graphJobKindSchema,
  payload: z.record(z.string(), z.unknown()).default({}),
  priority: z.number().int().min(0).max(100).default(50),
  dedupeKey: z.string().min(1).optional(),
});

export const listJobsInputSchema = z.object({
  status: graphJobStatusSchema.optional(),
  kind: graphJobKindSchema.optional(),
  limit: z.number().int().min(1).max(100).default(25),
}).default({ limit: 25 });

export const runJobInputSchema = z.object({
  jobId: z.string().uuid().optional(),
}).default({});

export const eventFeedInputSchema = z.object({
  afterCursor: z.string().min(1).optional(),
  limit: z.number().int().min(1).max(500).default(100),
  order: z.enum(["asc", "desc"]).optional(),
}).default({ limit: 100 });

export type NodeType = z.infer<typeof nodeTypeSchema>;
export type SourceKind = z.infer<typeof sourceKindSchema>;
export type MetadataFilter = z.infer<typeof metadataFilterSchema>;
export type GraphSource = z.infer<typeof graphSourceSchema>;
export type GraphSourceSummary = z.infer<typeof graphSourceSummarySchema>;
export type TextUnit = z.infer<typeof textUnitSchema>;
export type GraphNode = z.infer<typeof graphNodeSchema>;
export type GraphEdge = z.infer<typeof graphEdgeSchema>;
export type EdgeInvalidationReason = z.infer<typeof edgeInvalidationReasonSchema>;
export type GraphAnnotation = z.infer<typeof graphAnnotationSchema>;
export type SearchInput = z.infer<typeof searchInputSchema>;
export type ReadInput = z.infer<typeof readInputSchema>;
export type NeighborhoodInput = z.input<typeof neighborhoodInputSchema>;
export type LinkInput = z.infer<typeof linkInputSchema>;
export type InvalidateEdgeInput = z.infer<typeof invalidateEdgeInputSchema>;
export type ReadSourceInput = z.infer<typeof readSourceInputSchema>;
export type ReadDocumentInput = z.infer<typeof readDocumentInputSchema>;
export type RecallInput = z.input<typeof recallInputSchema>;
export type GraphChatHistoryMessage = z.infer<typeof graphChatHistoryMessageSchema>;
export type GraphChatInput = z.input<typeof graphChatInputSchema>;
export type IngestInput = z.infer<typeof ingestInputSchema>;
export type CaptureInput = z.infer<typeof captureInputSchema>;
export type AnnotateInput = z.infer<typeof annotateInputSchema>;
export type UpdateInput = z.infer<typeof updateInputSchema>;
export type ProjectInput = z.infer<typeof projectInputSchema>;
export type GraphView = z.infer<typeof graphViewSchema>;
export type CreateViewInput = z.infer<typeof createViewInputSchema>;
export type ListViewsInput = z.infer<typeof listViewsInputSchema>;
export type ReadViewInput = z.infer<typeof readViewInputSchema>;
export type DeleteViewInput = z.infer<typeof deleteViewInputSchema>;
export type GraphJobKind = z.infer<typeof graphJobKindSchema>;
export type GraphJobStatus = z.infer<typeof graphJobStatusSchema>;
export type EnqueueJobInput = z.infer<typeof enqueueJobInputSchema>;
export type ListJobsInput = z.infer<typeof listJobsInputSchema>;
export type RunJobInput = z.infer<typeof runJobInputSchema>;
export type EventFeedInput = z.infer<typeof eventFeedInputSchema>;
export type GrepInput = z.input<typeof grepInputSchema>;
export type ListSourcesInput = z.input<typeof listSourcesInputSchema>;
export type QuoteEvidenceRef = z.input<typeof quoteEvidenceRefSchema>;
export type RememberInput = z.input<typeof rememberInputSchema>;
export type ForgetInput = z.infer<typeof forgetInputSchema>;
export type ShareInput = z.infer<typeof shareInputSchema>;
export type ShareableInput = z.infer<typeof shareableInputSchema>;
export type ReadAnyInput = z.infer<typeof readAnyInputSchema>;
