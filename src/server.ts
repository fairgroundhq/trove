import { createHash, randomUUID } from "node:crypto";
import { existsSync, realpathSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { serve } from "@hono/node-server";
import { serveStatic } from "@hono/node-server/serve-static";
import { createMcpHandler, type AuthInfo } from "@modelcontextprotocol/server";
import { Hono, type Context as HonoContext } from "hono";
import { bodyLimit } from "hono/body-limit";
import { compress } from "hono/compress";
import { cors } from "hono/cors";
import { getSkill, llmsTxt, loadMcpSkillCatalog, skillsIndexMarkdown } from "./skills.js";
import { z } from "zod";
import {
  annotateInputSchema,
  captureInputSchema,
  createViewInputSchema,
  deleteViewInputSchema,
  enqueueJobInputSchema,
  shareInputSchema,
  shareableInputSchema,
  graphChatInputSchema,
  grepInputSchema,
  ingestInputSchema,
  listViewsInputSchema,
  listJobsInputSchema,
  projectInputSchema,
  readViewInputSchema,
  readDocumentInputSchema,
  readSourceInputSchema,
  listSourcesInputSchema,
  runJobInputSchema,
  updateInputSchema,
  upsertSourceInputSchema,
  writeSpaceSchema,
  type IngestInput,
} from "./contracts.js";
import { deleteSourceByExternalId, ingest, upsertSource } from "./agentOps.js";
import {
  deleteCleanupSources,
  deleteSourcesInputSchema,
  discoverCleanupCandidates,
  personalCleanupContext,
  retireCleanupNotes,
  retireNotesInputSchema,
} from "./cleanup.js";
import { TeamSpaceError } from "./spaces.js";
import {
  AuthError,
  applyImpersonation,
  applySpaceTargeting,
  assertStrictProductionConfig,
  authErrorBody,
  isAdminCaller,
  listServiceTokenSummaries,
  operationContextFromAuth,
  requireAuthFromHeaders,
  resolveAuthMode,
  type AuthContext,
  type AuthMode,
  type AuthResolvers,
  type TroveScope,
} from "./auth.js";
import {
  createApiKeyResolver,
  createClerkResolver,
  createOAuthResolver,
  createServiceOwnerResolver,
  createSpacesResolver,
  PRE_APPROVED_METADATA_KEY,
} from "./clerkAuth.js";
import {
  buildProtectedResourceMetadata,
  requestOrigin,
  resourceMetadataUrl,
} from "./oauthMetadata.js";
import { createGraphStore } from "./createStore.js";
import {
  decodeSourceCursor,
  ownerScope,
  type GraphEvent,
  type GraphOperationContext,
  type GraphStore,
} from "./graphCore.js";
import { isSmokeEvent } from "./events.js";
import { scopeEnqueueInput } from "./jobs.js";
import { buildMemoryIndex } from "./memoryIndex.js";
import { buildMorningBriefing, buildTopicBrief } from "./briefing.js";
import { attachLiveEventBridge, publishLiveEvent } from "./liveEvents.js";
import { createPgNotifier, PG_CHANNEL_EVENT, PG_CHANNEL_JOB } from "./pgNotify.js";
import { buildCompositionSwarm, buildVitalitySwarm, classifyGraphVitality } from "./vitality.js";
import { sourceDaySeries } from "./sourceStats.js";
import { jobResultAs } from "./jobResults.js";
import { flushTracing, startTracing, tracingEnabled } from "./tracing.js";
import { createGraphChatModelFromEnv } from "./chatModel.js";
import { graphChatResponse } from "./graphChat.js";
import { startJobWorker } from "./jobWorker.js";
import {
  declaresTasksExtension,
  drainExportTasks,
  isTasksMethodRequest,
  type JsonRpcRequestLike,
  McpTaskStore,
  startExportObsidianTask,
  TASKS_EXTENSION_ID,
  taskAckResult,
  taskCreateResult,
  taskDetailedResult,
  type TaskViewer,
} from "./mcpTasks.js";
import { createTroveMcpServerWithPrimer } from "./mcpTools.js";
import { buildObsidianVaultExport } from "./obsidianExport.js";
import { PgGraphStore } from "./pgStore.js";
import { troveTools, visibleTiers } from "./toolDefinitions.js";
import { UserStore, type ApiKeySummary } from "./users.js";
import {
  BillingProviderError,
  FOUNDING_ENDS_AT,
  FOUNDING_PRICE_USD_MONTHLY,
  PLANS,
  PlanLimitError,
  WebhookSignatureError,
  assertRoomFor,
  assertRoomForChat,
  assertRoomForImport,
  assertRoomForMediaIngest,
  assertRoomForRecall,
  assertRoomForStorage,
  billingConfigFromEnv,
  createCheckout,
  createPortalLink,
  effectivePlan,
  isFoundingFreeActive,
  isFoundingMember,
  nextUtcMonthIso,
  proProductIds,
  resolvePlanLimits,
  subscriptionUpdateFromEvent,
  utcPeriodYm,
  verifyWebhook,
  type PlanId,
} from "./billing.js";
import { BillingStore } from "./billingStore.js";
import {
  blobConfigFromEnv,
  buildObjectKey,
  deleteObject,
  formatStorageUri,
  getObjectBytes,
  headObject,
  isValidObjectKeyForOwner,
  parseStorageUri,
  presignGetUrl,
  presignPutUrl,
  putObject,
} from "./blobStore.js";
import {
  DocumentExtractionError,
  detectDocumentFormat,
  extractDocumentText,
} from "./documentExtract.js";
import {
  assertNoSecretsInTeamMedia,
  extractMediaText,
  finalizeSourceInputSchema,
  normalizeUploadMime,
  resolveFinalizeFilename,
  resolveUploadOwnerId,
  sourceKindForMime,
  uploadUrlInputSchema,
  type ExtractedMediaText,
} from "./multimodal.js";
import {
  InMemoryOrgStore,
  PgOrgStore,
  type OrgStore,
} from "./orgStore.js";
import {
  loopsConfigFromEnv,
  notifyFirstSignIn,
  notifyPlanUpgraded,
  notifyWaitlistApproved,
} from "./loops.js";
import { createWeeklyDigestTicker } from "./weeklyDigest.js";
import { RateLimitError, RateLimiter, clientIpFromHeaders, type RateLimitBucket } from "./rateLimit.js";
import { DASHBOARD_PATHS, dashboardCacheControl } from "./webRoutes.js";
import { Lifecycle, lifecycleConfigFromEnv } from "./lifecycle.js";
import { runLifecycleDailyPass, startLifecycleDaily } from "./lifecycleDaily.js";
import { createClerkClient } from "@clerk/backend";
import { createAdminOrgsRouter } from "./routes/adminOrgs.js";
import { createHealthRouter } from "./routes/health.js";
import { buildOpenApiDocument } from "./openapi.js";
import { createGraphRouter, dashboardScope } from "./routes/graph.js";
import { createMemoryRouter, liveOwnerForOperation, parseJsonOrThrow } from "./routes/memory.js";
import { createPolicyRouter } from "./routes/policy.js";
import { createReceiptsRouter } from "./routes/receipts.js";
import { createGraduatedSkillsRouter } from "./routes/skills.js";
import { createPostHogProxyHandler } from "./routes/posthogProxy.js";
import {
  InMemoryGraduatedSkillStore,
  PgGraduatedSkillStore,
  type GraduatedSkillStore,
} from "./graduatedSkills.js";
import {
  createReceiptAndIdempotencyHooks,
  InMemoryReceiptStore,
  PgReceiptStore,
  type RecallReceiptStore,
} from "./receipts.js";
import {
  composeTroveHooks,
  createTroveService,
  type TroveServiceHooks,
} from "./troveService.js";
import {
  createPolicyHooks,
  InMemoryPolicyStore,
  PgPolicyStore,
  PolicyViolationError,
  seedPolicyFromFile,
  type WorkspacePolicyStore,
} from "./workspacePolicy.js";

const KB = 1024;
const MB = 1024 * 1024;
const WELCOMED_CACHE_CAP = 2_000;
/** Identity the server stamps in every result's _meta (2026-07-28 SHOULD). */
const TROVE_MCP_SERVER_INFO = { name: "trove", version: "0.2.0" };
const JSON_RPC_HEADERS = { "content-type": "application/json" };
const MARKDOWN = "text/markdown; charset=utf-8";
const SKILLS_CACHE = "public, max-age=300";

const sourceAssetIdParamSchema = z.string().uuid();

const createKeyInputSchema = z.object({
  name: z.string().min(1).max(80),
  scopes: z.array(z.enum(["graph:read", "graph:write", "graph:export"])).min(1),
});

const approveUserInputSchema = z.object({
  clerkUserId: z.string().min(1),
});

const setUserStatusInputSchema = z.object({
  clerkUserId: z.string().min(1),
  status: z.enum(["active", "waitlisted", "suspended"]),
});

const updateCommunicationsInputSchema = z.object({
  digestOptOut: z.boolean(),
});

const checkoutInputSchema = z.object({
  interval: z.enum(["monthly", "yearly"]).optional(),
}).optional();

const waitlistInputSchema = z.object({ email: z.string().trim().toLowerCase().email().max(254) });

const updateBillingPlanInputSchema = z.object({
  name: z.string().trim().min(1).max(64).optional(),
  noteLimit: z.number().int().min(0).nullable().optional(),
  importBytesLimit: z.number().int().min(0).nullable().optional(),
  monthlyRecallLimit: z.number().int().min(0).nullable().optional(),
  monthlyChatLimit: z.number().int().min(0).nullable().optional(),
  storageBytesLimit: z.number().int().min(0).nullable().optional(),
  maxFileBytes: z.number().int().min(0).nullable().optional(),
  monthlyMediaIngestLimit: z.number().int().min(0).nullable().optional(),
  priceUsdMonthly: z.number().int().min(0).optional(),
  priceUsdYearly: z.number().int().min(0).optional(),
});

const setLimitOverridesInputSchema = z.object({
  noteLimit: z.number().int().min(0).nullable().optional(),
  importBytesLimit: z.number().int().min(0).nullable().optional(),
  monthlyRecallLimit: z.number().int().min(0).nullable().optional(),
  monthlyChatLimit: z.number().int().min(0).nullable().optional(),
  storageBytesLimit: z.number().int().min(0).nullable().optional(),
  maxFileBytes: z.number().int().min(0).nullable().optional(),
  monthlyMediaIngestLimit: z.number().int().min(0).nullable().optional(),
});

/** Pull the trove AuthContext back out of the authInfo pass-through. */
function mcpAuthContextFrom(authInfo: AuthInfo | undefined): AuthContext | undefined {
  const carried = (authInfo?.extra as { troveAuth?: AuthContext } | undefined)?.troveAuth;
  if (carried) return carried;
  // serveStdio-style callers pass no authInfo; without one the surface is the
  // full local-dev toolset, which only happens here when auth is disabled.
  return undefined;
}

function troveMcpAuthInfo(authContext: AuthContext, authorization: string | undefined): AuthInfo {
  return {
    token: parseBearer(authorization) ?? "",
    clientId: authContext.actorId,
    scopes: authContext.scopes,
    extra: { troveAuth: authContext },
  };
}

function parseBearer(authorization: string | undefined): string | null {
  if (!authorization) return null;
  const [scheme, token] = authorization.split(" ", 2);
  return scheme?.toLowerCase() === "bearer" && token ? token : null;
}

async function readJsonBody(request: Request): Promise<unknown> {
  try {
    return JSON.parse(await request.text());
  } catch {
    // A body the JSON parser rejects is the SDK handler's problem to answer
    // (it owns the protocol-level parse errors), not the seam's.
    return undefined;
  }
}

function isToolCallFor(parsed: unknown, toolName: string): parsed is JsonRpcRequestLike {
  if (typeof parsed !== "object" || parsed === null) return false;
  const method = (parsed as { method?: unknown }).method;
  if (method !== "tools/call") return false;
  const params = (parsed as { params?: unknown }).params;
  if (typeof params !== "object" || params === null) return false;
  return (params as { name?: unknown }).name === toolName;
}

function taskViewerFrom(authContext: AuthContext): TaskViewer {
  return {
    actorId: authContext.actorId,
    ownerId: authContext.ownerId,
    superuser: authContext.superuser,
  };
}

function jsonRpcResultResponse(id: unknown, result: unknown): Response {
  if (id === undefined) return new Response(null, { status: 202 });
  return new Response(JSON.stringify({ jsonrpc: "2.0", id, result }), { status: 200, headers: JSON_RPC_HEADERS });
}

function jsonRpcErrorResponse(id: unknown, code: number, message: string, data?: unknown): Response {
  if (id === undefined) return new Response(null, { status: 202 });
  return new Response(
    JSON.stringify({ jsonrpc: "2.0", id, error: { code, message, ...(data === undefined ? {} : { data }) } }),
    { status: 200, headers: JSON_RPC_HEADERS },
  );
}

function billingProviderFailure(context: HonoContext, error: unknown): Response {
  if (error instanceof BillingProviderError) {
    console.error("[billing]", error.message);
    return context.json({ error: "billing_unavailable", message: "The payment provider could not be reached. Try again in a minute." }, 502);
  }
  throw error;
}

function publicBaseUrl(context: { req: { url: string; header: (name: string) => string | undefined } }): string {
  const url = new URL(context.req.url);
  const proto = context.req.header("x-forwarded-proto") ?? url.protocol.replace(":", "");
  const host = context.req.header("x-forwarded-host") ?? context.req.header("host") ?? url.host;
  return `${proto}://${host}`;
}

export type CreateAppDeps = {
  store: GraphStore;
  driver?: string;
  authResolvers?: AuthResolvers;
  authorizeRequest?: (headers: Headers, scopes: TroveScope[]) => Promise<AuthContext | Response>;
  resolveAuthMode?: () => AuthMode;
  chatModel?: ReturnType<typeof createGraphChatModelFromEnv>;
  userStore?: UserStore | null;
  orgStore?: OrgStore | null;
  billing?: ReturnType<typeof billingConfigFromEnv>;
  billingStore?: BillingStore | null;
  blobConfig?: ReturnType<typeof blobConfigFromEnv>;
  loops?: ReturnType<typeof loopsConfigFromEnv>;
  lifecycle?: Lifecycle;
  taskStore?: McpTaskStore | null;
  mcpSkills?: Awaited<ReturnType<typeof loadMcpSkillCatalog>>;
  clerkBackend?: ReturnType<typeof createClerkClient> | null;
  rateLimiter?: RateLimiter;
  policyStore?: WorkspacePolicyStore;
  receiptStore?: RecallReceiptStore;
  graduatedSkillStore?: GraduatedSkillStore;
  clerkPublishableKey?: string | null;
  posthogToken?: string | null;
  onMcpHandler?: (handler: ReturnType<typeof createMcpHandler>) => void;
};

export type ServerDependencies = CreateAppDeps;

/**
 * Build the Trove Hono HTTP + MCP application with injected dependencies and
 * zero module-level side effects (no DB pools, no sockets, no background timers).
 */
export function createApp(deps: CreateAppDeps): Hono {
  const { store } = deps;
  const driver = deps.driver ?? (store instanceof PgGraphStore ? "postgres" : "memory");
  const authResolvers: AuthResolvers = deps.authResolvers ?? {};
  const chatModel = deps.chatModel ?? null;
  const userStore = deps.userStore ?? null;
  const billing = deps.billing ?? null;
  const billingStore = deps.billingStore ?? null;
  const blobConfig = deps.blobConfig ?? null;
  const loops = deps.loops ?? null;
  const lifecycle = deps.lifecycle ?? new Lifecycle({ loops: null, slackWebhookUrl: null });
  const lifecycleProducts = {
    annualProductId: billing?.proAnnualProductId ?? null,
    foundingProductId: billing?.proFoundingProductId ?? null,
  };
  const taskStore = deps.taskStore ?? null;
  const clerkBackend = deps.clerkBackend ?? null;
  const rateLimiter = deps.rateLimiter ?? new RateLimiter();
  const getAuthMode = deps.resolveAuthMode ?? (() => resolveAuthMode(process.env, authResolvers));

  const pgPool = store instanceof PgGraphStore ? store.getPool() : undefined;
  const orgStore: OrgStore | null = deps.orgStore !== undefined
    ? deps.orgStore
    : pgPool
      ? new PgOrgStore({ pool: pgPool })
      : new InMemoryOrgStore({ store });
  const policyStore: WorkspacePolicyStore = deps.policyStore
    ?? (pgPool ? new PgPolicyStore(pgPool) : new InMemoryPolicyStore());
  const receiptStore: RecallReceiptStore = deps.receiptStore
    ?? (pgPool ? new PgReceiptStore(pgPool) : new InMemoryReceiptStore());
  const graduatedSkillStore: GraduatedSkillStore = deps.graduatedSkillStore
    ?? (pgPool ? new PgGraduatedSkillStore(pgPool) : new InMemoryGraduatedSkillStore());

  const utilityCountsHook: TroveServiceHooks = {
    beforeRecall(ctx) {
      const scope = ownerScope(ctx.context);
      const ownerId = scope.scoped ? scope.ownerId : null;
      ctx.meta.loadUtilityCounts = (nodeIds: string[]) => receiptStore.getUtilityCounts(ownerId, nodeIds);
    },
  };
  const service = createTroveService(
    store,
    composeTroveHooks(
      createPolicyHooks(policyStore),
      createReceiptAndIdempotencyHooks(receiptStore),
      utilityCountsHook,
    ),
  );

  let mcpSkillsPromise: Promise<Awaited<ReturnType<typeof loadMcpSkillCatalog>>> | null = null;
  const getMcpSkills = () => {
    if (deps.mcpSkills) return Promise.resolve(deps.mcpSkills);
    mcpSkillsPromise ??= loadMcpSkillCatalog();
    return mcpSkillsPromise;
  };

  const welcomedUsers = new Set<string>();
  function markWelcomedInMemory(userId: string): void {
    if (welcomedUsers.size >= WELCOMED_CACHE_CAP) {
      const oldest = welcomedUsers.values().next();
      if (!oldest.done) welcomedUsers.delete(oldest.value);
    }
    welcomedUsers.add(userId);
  }

  function enforceRateLimit(
    auth: AuthContext | undefined,
    bucket: RateLimitBucket,
    headers?: Headers,
  ): void {
    if (bucket === "webhook" || bucket === "waitlist") {
      rateLimiter.assertAllowed(bucket, `ip:${headers ? clientIpFromHeaders(headers) : "unknown"}`);
      return;
    }
    // Only rate-limit signed-in hosted accounts when billing is active;
    // admins and self-hosted/service callers pass without SaaS throttling.
    if (!billingStore || !auth?.identity || auth.identity.role === "admin") return;
    rateLimiter.assertAllowed(bucket, `user:${auth.identity.userId}`);
  }

  /** Run a metered check; when it refuses, tell the lifecycle once before rethrowing. */
  async function meteredCheck(
    auth: AuthContext,
    plan: Awaited<ReturnType<typeof resolveCallerBilling>>["plan"],
    period: string,
    check: () => void,
  ): Promise<void> {
    try {
      check();
    } catch (error) {
      if (error instanceof PlanLimitError && auth.identity) {
        void lifecycle.limitReached(
          { id: auth.identity.userId, email: auth.identity.email },
          plan,
          error.metric,
          period,
        );
      }
      throw error;
    }
  }

  async function resolveCallerBilling(auth: AuthContext) {
    const userId = auth.identity!.userId;
    const [account, allPlans] = await Promise.all([
      billingStore!.account(userId),
      billingStore!.plans(),
    ]);
    const planId = effectivePlan(account);
    const plan = resolvePlanLimits(allPlans[planId], account?.limitOverrides);
    return {
      account,
      allPlans,
      planId,
      plan,
      ownerId: auth.ownerId ?? userId,
    };
  }

  /**
   * Throws PlanLimitError when this caller's plan has no room for another note
   * or imported document. Only metered: a signed-in account writing to its own
   * space. Service tokens, admins, "view as" sessions, team spaces and revisions
   * of an existing note all pass, as does every write when billing is off.
   */
  async function assertRoomToWrite(
    auth: AuthContext | undefined,
    write: { space?: string | undefined; revises: boolean; importBytes?: number },
  ): Promise<void> {
    enforceRateLimit(auth, write.importBytes !== undefined ? "ingest" : "write");
    if (!billingStore || !auth?.identity || auth.impersonating) return;
    if (auth.identity.role === "admin" || write.space === "team") return;
    if (write.importBytes !== undefined) {
      const { plan, ownerId } = await resolveCallerBilling(auth);
      if (plan.importBytesLimit === null) return;
      const imported = await billingStore.importedBytes(ownerId);
      await meteredCheck(auth, plan, "all", () => assertRoomForImport(plan, imported, write.importBytes!));
      return;
    }
    if (write.revises) return;
    const { plan, ownerId } = await resolveCallerBilling(auth);
    if (plan.noteLimit === null) return;
    const liveNotes = await billingStore.liveNotes(ownerId);
    await meteredCheck(auth, plan, "all", () => assertRoomFor(plan, liveNotes));
    // Notes only count up one at a time, so the note this write adds is the one that can cross 80%.
    void lifecycle.usageMoved(
      { id: auth.identity.userId, email: auth.identity.email },
      plan,
      "notes",
      liveNotes + 1,
      "all",
    );
  }

  function recordImportAdded(auth: AuthContext | undefined, space: string | undefined, importBytes: number): void {
    if (!billingStore || !auth?.identity || auth.impersonating || space === "team") return;
    billingStore.noteImportAdded(auth.ownerId ?? auth.identity.userId, importBytes);
  }

  /**
   * Throws PlanLimitError when this caller's plan cannot accept another media
   * upload (single-file cap, total media storage, or monthly media ingests).
   * Rate limiting is enforced separately by the caller.
   */
  async function assertRoomForMediaUpload(
    auth: AuthContext | undefined,
    upload: { space?: string | undefined; byteSize: number },
  ): Promise<{
    plan: Awaited<ReturnType<typeof resolveCallerBilling>>["plan"];
    ownerId: string;
    period: string;
  } | null> {
    if (!billingStore || !auth?.identity || auth.impersonating) return null;
    if (auth.identity.role === "admin" || upload.space === "team") return null;
    const { plan, ownerId } = await resolveCallerBilling(auth);
    const period = utcPeriodYm();
    const [usedStorage, usedMediaIngests] = await Promise.all([
      billingStore.storageBytes(ownerId),
      billingStore.monthlyMediaIngests(ownerId, period),
    ]);
    await meteredCheck(auth, plan, "all", () => assertRoomForStorage(plan, usedStorage, upload.byteSize));
    await meteredCheck(auth, plan, period, () => assertRoomForMediaIngest(plan, usedMediaIngests));
    return { plan, ownerId, period };
  }

  /**
   * Throws PlanLimitError when this caller has exhausted their monthly recall
   * allowance, and records the recall when allowed. Direct read/grep/export are
   * never metered.
   */
  async function assertRoomToRecall(auth: AuthContext | undefined): Promise<void> {
    enforceRateLimit(auth, "recall");
    if (!billingStore || !auth?.identity || auth.impersonating) return;
    if (auth.identity.role === "admin") return;
    const { plan, ownerId } = await resolveCallerBilling(auth);
    const period = utcPeriodYm();
    if (plan.monthlyRecallLimit !== null) {
      const used = await billingStore.monthlyRecalls(ownerId);
      await meteredCheck(auth, plan, period, () => assertRoomForRecall(plan, used));
    }
    const recalls = await billingStore.recordRecall(ownerId);
    void lifecycle.usageMoved({ id: auth.identity.userId, email: auth.identity.email }, plan, "recalls", recalls, period);
  }

  /**
   * Throws PlanLimitError when this caller has exhausted their monthly AI
   * graph-chat (LLM prose) allowance, and records the call when allowed.
   */
  async function assertRoomToChat(auth: AuthContext | undefined): Promise<void> {
    enforceRateLimit(auth, "graph_chat");
    if (!billingStore || !auth?.identity || auth.impersonating) return;
    if (auth.identity.role === "admin") return;
    const { plan, ownerId } = await resolveCallerBilling(auth);
    const period = utcPeriodYm();
    if (plan.monthlyChatLimit !== null) {
      const used = await billingStore.monthlyChats(ownerId);
      await meteredCheck(auth, plan, period, () => assertRoomForChat(plan, used));
    }
    const chats = await billingStore.recordChat(ownerId);
    void lifecycle.usageMoved({ id: auth.identity.userId, email: auth.identity.email }, plan, "chats", chats, period);
  }

  const authorizeRequest = deps.authorizeRequest ?? (async (headers: Headers, scopes: TroveScope[]): Promise<AuthContext | Response> => {
    try {
      const auth = await requireAuthFromHeaders(headers, scopes, "http", authResolvers, orgStore);
      const targeted = await applySpaceTargeting(auth, headers, undefined, orgStore);
      // With no user directory (no DATABASE_URL) nothing resolves, so the header
      // is refused rather than ignored — a silently dropped impersonation would
      // write into the caller's own graph while the caller believed otherwise.
      return await applyImpersonation(targeted, headers, async (clerkUserId) => {
        const user = await userStore?.userByClerkId(clerkUserId);
        return user
          ? { userId: user.id, clerkUserId: user.clerkUserId, email: user.email, role: user.role, status: user.status }
          : null;
      });
    } catch (error) {
      if (error instanceof AuthError) return new Response(JSON.stringify(authErrorBody(error)), {
        status: error.status,
        headers: { "content-type": "application/json" },
      });
      throw error;
    }
  });

  /**
   * Always the real caller, never an impersonated account: API keys are bearer
   * credentials that outlive the "view as" session, so viewing as a member must
   * not read, mint or revoke their keys.
   */
  function requireIdentity(auth: AuthContext): Response | NonNullable<AuthContext["identity"]> {
    const identity = auth.identity;
    if (!identity || !userStore) {
      return new Response(
        JSON.stringify({ error: "clerk_required", message: "Sign in with Clerk to manage API keys." }),
        { status: 403, headers: { "content-type": "application/json" } },
      );
    }
    return identity;
  }

  function requireAdmin(auth: AuthContext): Response | NonNullable<AuthContext["identity"]> {
    const identity = requireIdentity(auth);
    if (identity instanceof Response) return identity;
    if (identity.role !== "admin" || identity.status !== "active") {
      return new Response(
        JSON.stringify({ error: "admin_required", message: "Superuser access required." }),
        { status: 403, headers: { "content-type": "application/json" } },
      );
    }
    return identity;
  }

  const mcpHandler = createMcpHandler(
    async (ctx) => {
      const authContext = mcpAuthContextFrom(ctx.authInfo);
      const mcpSkills = await getMcpSkills();
      return createTroveMcpServerWithPrimer(store, authContext, {
        era: ctx.era,
        tasks: taskStore !== null,
        skills: mcpSkills,
        policyStore,
        receiptStore,
        graduatedSkillStore,
        service,
        beforeWrite: (write) => assertRoomToWrite(authContext, write),
        afterImport: ({ space, importBytes }) => recordImportAdded(authContext, space, importBytes),
        beforeRecall: () => assertRoomToRecall(authContext),
      });
    },
    { onerror: (error) => console.error("[mcp]", error) },
  );
  deps.onMcpHandler?.(mcpHandler);

  /** tasks/get | tasks/update | tasks/cancel, dispatched ahead of the SDK. */
  async function tasksMethodResponse(parsed: JsonRpcRequestLike, authContext: AuthContext): Promise<Response> {
    if (!declaresTasksExtension(parsed)) {
      // The extension's methods exist only for clients that declared the
      // capability — on any request shape (spec: MUST return -32021).
      return jsonRpcErrorResponse(parsed.id, -32021, "Missing required client capability", {
        requiredCapabilities: { extensions: { [TASKS_EXTENSION_ID]: {} } },
      });
    }
    if (!taskStore) {
      return jsonRpcErrorResponse(parsed.id, -32603, "Task store unavailable (no DATABASE_URL configured).");
    }
    const taskId = (parsed.params as { taskId?: unknown } | undefined)?.taskId;
    if (typeof taskId !== "string") {
      return jsonRpcErrorResponse(parsed.id, -32602, "Invalid params: taskId is required.");
    }
    const task = await taskStore.get(taskId, taskViewerFrom(authContext));
    if (!task) {
      return jsonRpcErrorResponse(parsed.id, -32602, "Failed to retrieve task: Task not found");
    }
    if (parsed.method === "tasks/get") {
      return jsonRpcResultResponse(parsed.id, taskDetailedResult(task, TROVE_MCP_SERVER_INFO));
    }
    if (parsed.method === "tasks/update") {
      // Trove tasks never enter input_required (no mid-task elicitation), so
      // no input request is ever outstanding — per spec, responses for
      // non-outstanding keys are ignored and the update is acknowledged.
      return jsonRpcResultResponse(parsed.id, taskAckResult(TROVE_MCP_SERVER_INFO));
    }
    // tasks/cancel: cooperative. The row flips to cancelled only if the work
    // had not finished; either way the client is done with the handle.
    await taskStore.cancel(taskId);
    return jsonRpcResultResponse(parsed.id, taskAckResult(TROVE_MCP_SERVER_INFO));
  }

  /**
   * export_obsidian with the tasks extension negotiated: insert the durable
   * task row (its commit is the extension's "durably created" requirement),
   * answer tools/call with the task handle, run the export off the request,
   * and let the client poll tasks/get for the CallToolResult.
   */
  async function exportObsidianTaskResponse(parsed: JsonRpcRequestLike, authContext: AuthContext): Promise<Response> {
    const owner = operationContextFromAuth(authContext);
    const task = await taskStore!.create({
      kind: "export_obsidian",
      request: {
        tool: "export_obsidian",
        arguments: (parsed.params as { arguments?: unknown } | undefined)?.arguments ?? {},
      },
      viewer: taskViewerFrom(authContext),
    });
    startExportObsidianTask(store, taskStore!, task.id, owner);
    return jsonRpcResultResponse(parsed.id, taskCreateResult(task, TROVE_MCP_SERVER_INFO));
  }

  const app = new Hono();
  const compressMiddleware = compress();
  const onPayloadTooLarge = (context: HonoContext) =>
    context.json({ error: "payload_too_large", message: "Request body exceeds the maximum allowed size." }, 413);
  const defaultApiBodyLimit = bodyLimit({ maxSize: 2 * MB, onError: onPayloadTooLarge });

// Note: `app.<method>(...)` registrations below stay flush-left so
// `tests/web-routes.test.ts`'s static route-table check (`^app\.`) keeps
// verifying every route registered directly on `app` against DASHBOARD_PATHS.

// Compress JSON API responses and static assets (skips SSE streams and proxied PostHog payloads).
app.use("*", async (context, next) => {
  const path = context.req.path;
  if (path === "/v1/graph-chat" || path === "/v1/chat" || path === "/v1/events/stream" || path === "/mcp" || path.startsWith("/pulse/")) {
    return next();
  }
  return compressMiddleware(context, next);
});

app.use("/v1/billing/webhook", bodyLimit({ maxSize: 256 * KB, onError: onPayloadTooLarge }));
app.use("/v1/ingest", bodyLimit({ maxSize: 10 * MB, onError: onPayloadTooLarge }));
app.use("/v1/sources/upload", bodyLimit({ maxSize: 20 * MB, onError: onPayloadTooLarge }));
app.use("/mcp", bodyLimit({ maxSize: 10 * MB, onError: onPayloadTooLarge }));
app.use("/v1/*", async (context, next) => {
  const path = context.req.path;
  if (path === "/v1/ingest" || path === "/v1/billing/webhook" || path === "/v1/sources/upload") return next();
  return defaultApiBodyLimit(context, next);
});

app.use("/mcp", cors({
  origin: "*",
  allowMethods: ["GET", "POST", "DELETE", "OPTIONS"],
  allowHeaders: [
    "Authorization",
    "Content-Type",
    "X-Trove-Interface",
    "X-Trove-Space",
    "X-Trove-Org",
    "X-Request-Id",
    "mcp-session-id",
    "Last-Event-ID",
    "mcp-protocol-version",
    // Required on every 2026-07-28 POST (SEP-2243): without these in the CORS
    // allowlist a browser connector (claude.ai, Cursor web) cannot send them,
    // and every request dies at the -32020 header check.
    "Mcp-Method",
    "Mcp-Name",
    "Mcp-Param-*",
  ],
  exposeHeaders: ["mcp-session-id", "mcp-protocol-version"],
}));

// Mount modular domain routers (health/readiness, graph/events, core memory CRUD, Wave 2 policy/receipts/skills, admin orgs).
app.route("/", createHealthRouter({ store, driver, authorizeRequest, resolveAuthMode: getAuthMode }));

// The published contract for the source and read routes; public, like /health.
const openApiDocument = buildOpenApiDocument();
app.get("/v1/openapi.json", (context) => context.json(openApiDocument));
app.route("/", createGraphRouter({ store, authorizeRequest }));
app.route("/", createMemoryRouter({
  store,
  service,
  authorizeRequest,
  assertRoomToWrite,
  assertRoomToRecall,
  onForgetTombstoned: (auth) => {
    if (billingStore && auth.identity && !auth.impersonating) {
      billingStore.invalidateUsage(auth.ownerId ?? auth.identity.userId);
    }
  },
}));
app.route("/", createPolicyRouter({ policyStore, authorizeRequest }));
app.route("/", createReceiptsRouter({ store, receiptStore, authorizeRequest }));
app.route("/", createGraduatedSkillsRouter({ graduatedSkillStore, authorizeRequest }));
app.route("/", createAdminOrgsRouter({ orgStore, store, blobConfig, authorizeRequest }));

// OAuth 2.0 Protected Resource Metadata (RFC 9728). Browser MCP connectors
// (claude.ai) read this to discover the Clerk authorization server. Served at
// both the bare path and the /mcp-suffixed path, and left public + CORS-open.
const serveProtectedResourceMetadata = (context: HonoContext) => {
  const origin = requestOrigin(context.req.url, context.req.raw.headers);
  const metadata = buildProtectedResourceMetadata(origin);
  context.header("Access-Control-Allow-Origin", "*");
  if (!metadata) {
    return context.json({ error: "oauth_not_configured", message: "No Clerk publishable key configured." }, 404);
  }
  return context.json(metadata);
};
app.get("/.well-known/oauth-protected-resource", serveProtectedResourceMetadata);
app.get("/.well-known/oauth-protected-resource/mcp", serveProtectedResourceMetadata);

// Runtime frontend configuration for the web app (unauthenticated, never cached).
// Enables a single prebuilt image to configure Clerk, billing, org creation, and
// PostHog purely from runtime environment variables.
app.get("/v1/config", (context) => {
  const clerkPublishableKey =
    (deps.clerkPublishableKey !== undefined
      ? deps.clerkPublishableKey
      : (process.env.CLERK_PUBLISHABLE_KEY?.trim() || process.env.VITE_CLERK_PUBLISHABLE_KEY?.trim())) || null;
  const posthogToken =
    (deps.posthogToken !== undefined
      ? deps.posthogToken
      : (process.env.POSTHOG_PROJECT_TOKEN?.trim() || process.env.VITE_POSTHOG_PROJECT_TOKEN?.trim())) || null;
  const billingEnabled = billingStore !== null;
  context.header("Cache-Control", "no-store");
  return context.json({
    clerkPublishableKey,
    billingEnabled,
    posthogToken,
    allowOrgCreation: !billingEnabled,
    selfHosted: !billingEnabled,
  });
});

app.all("/mcp", async (context) => {
  try {
    const rawAuth = await requireAuthFromHeaders(context.req.raw.headers, ["graph:read"], "mcp", authResolvers, orgStore);
    const authContext = await applySpaceTargeting(rawAuth, context.req.raw.headers, context.req.query("space"), orgStore);

    // Tasks-extension seam. The io.modelcontextprotocol/tasks methods and
    // task-capable tools/call (export_obsidian) are dispatched HERE, ahead of
    // the SDK handler, because the SDK cannot serve them today: the v2 era
    // gate shadows the historical tasks/get / tasks/cancel core method names
    // with -32601 (typescript-sdk #2598, fix #2599 unmerged at 2.0.0) and the
    // high-level registerTool callback cannot author the "task" result
    // family. Everything else — both eras — goes to the SDK handler below.
    // See src/mcpTasks.ts for the durable Postgres task store.
    if (
      context.req.method === "POST"
      && (context.req.header("content-type") ?? "").startsWith("application/json")
    ) {
      const parsed = await readJsonBody(context.req.raw.clone());
      if (parsed !== undefined && !Array.isArray(parsed)) {
        if (isTasksMethodRequest(parsed)) {
          return tasksMethodResponse(parsed, authContext);
        }
        if (
          taskStore
          && isToolCallFor(parsed, "export_obsidian")
          // Same scope semantics as the tool handler: graph:admin is a
          // super-scope (src/auth.ts hasScope), so either grants export.
          && (authContext.scopes.includes("graph:admin") || authContext.scopes.includes("graph:export"))
          && declaresTasksExtension(parsed)
        ) {
          return exportObsidianTaskResponse(parsed, authContext);
        }
      }
    }

    return await mcpHandler.fetch(context.req.raw, { authInfo: troveMcpAuthInfo(authContext, context.req.header("authorization")) });
  } catch (error) {
    if (error instanceof AuthError) {
      // Point browser MCP clients at the resource metadata so they can start
      // the OAuth flow (RFC 9728 §5.1). Only meaningful on a 401.
      if (error.status === 401) {
        const origin = requestOrigin(context.req.url, context.req.raw.headers);
        context.header("WWW-Authenticate", `Bearer resource_metadata="${resourceMetadataUrl(origin)}"`);
      }
      return context.json(authErrorBody(error), error.status);
    }
    throw error;
  }
});

// Every REST body is parsed with a zod schema; without this a bad body fell
// through to Hono's default handler as a bare 500 and the caller never saw
// which field was wrong. Auth errors keep their own status codes above.
app.onError((error, context) => {
  if (error instanceof PolicyViolationError) {
    return context.json(error.toJSON(), 422);
  }
  if (error instanceof TeamSpaceError) return context.json({ error: error.code, message: error.message }, 400);
  if (error instanceof RateLimitError) {
    const { result } = error;
    context.header("Retry-After", String(result.retryAfterSeconds));
    context.header("RateLimit-Limit", String(result.limit));
    context.header("RateLimit-Remaining", "0");
    context.header("RateLimit-Reset", String(Math.ceil(result.resetAtMs / 1000)));
    return context.json({
      error: error.code,
      message: error.message,
      bucket: result.bucket,
      retryAfterSeconds: result.retryAfterSeconds,
    }, 429);
  }
  if (error instanceof PlanLimitError) {
    return context.json({
      error: error.code,
      message: error.message,
      plan: error.plan.id,
      metric: error.metric,
      used: error.used,
      limit: error.limit,
      ...(error.resetsAt ? { resetsAt: error.resetsAt } : {}),
    }, 402);
  }
  if (error instanceof z.ZodError) {
    return context.json({
      error: "invalid_input",
      message: error.issues.map((issue) => `${issue.path.join(".") || "body"}: ${issue.message}`).join("; "),
      issues: error.issues,
    }, 400);
  }
  console.error(error);
  return context.text("Internal Server Error", 500);
});

app.get("/v1/tools", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const tiers = visibleTiers(auth.scopes);
  return context.json({
    tools: troveTools
      .filter((tool) => tiers.has(tool.tier))
      .map((tool) => ({
        name: tool.name,
        tier: tool.tier,
        description: tool.description,
      })),
  });
});

// Graph routes (/v1/graph, /v1/graph/search, /v1/graph/expand, /v1/events*, /v1/timeline)
// are mounted from src/routes/graph.ts above.

app.get("/v1/stats", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;

  // ponytail: no "all" here; it would mean merging every rollup below. Graph has it.
  const scope = dashboardScope(auth, context.req.query("scope"), ["mine", "team"]);
  if (scope instanceof Response) return scope;
  const owner = scope.team ?? scope.own;
  const leaderboardMode = scope.choice === "team" ? "team" : "agents";
  const [snapshot, jobList, lintReport, sourceRows, memoryDays, memoryTimestamps, eventStats, leaderboard] = await Promise.all([
    store.exportGraph(owner, { includeContent: false }),
    store.jobs({ limit: 100 }, owner),
    store.lint(owner),
    store.sources({ limit: 5000 }, owner),
    store.memoryDays(owner),
    store.memoryTimestamps(owner),
    store.eventStats(owner),
    store.leaderboard(owner, { mode: leaderboardMode, days: 30, limit: 8 }),
  ]);

  // Two honest readings of the same rows. Domain time answers "when is this
  // document from" — the date it claims for itself; ingest time answers "when
  // did I add it". They diverge by months on an imported vault, and a chart
  // that only knows the first reads as broken to someone who just imported.
  const sourceDays = sourceDaySeries(sourceRows);

  // Newest first: jobs come back most-recent-first, so the first match is the
  // current answer and an older run must never overwrite it.
  const latestSelfTest = jobList
    .map((job) => {
      const result = jobResultAs(job, "recall_self_test");
      return result ? { ...result, ranAt: job.finishedAt ?? job.updatedAt } : null;
    })
    .find((row) => row !== null) ?? null;

  const countBy = <T>(items: T[], key: (item: T) => string): Array<{ key: string; count: number }> => {
    const counts = new Map<string, number>();
    for (const item of items) {
      const k = key(item);
      counts.set(k, (counts.get(k) ?? 0) + 1);
    }
    return [...counts.entries()]
      .map(([k, count]) => ({ key: k, count }))
      .sort((left, right) => right.count - left.count || left.key.localeCompare(right.key));
  };

  const topAccessed = [...snapshot.nodes]
    .filter((node) => node.accessCount > 0)
    .sort((left, right) => right.accessCount - left.accessCount || left.slug.localeCompare(right.slug))
    .slice(0, 10)
    .map((node) => ({
      id: node.id,
      slug: node.slug,
      title: node.title,
      type: node.type,
      accessCount: node.accessCount,
      lastAccessedAt: node.lastAccessedAt,
    }));

  // Job-queue churn is summarized on the health card; the activity feed shows
  // memory writes. Read newest-first so recency never depends on how far any
  // forward walk got (the log outgrew that window once already).
  const JOB_ACTIONS = new Set(["enqueue_job", "run_job", "fail_job"]);
  const recentEvents: GraphEvent[] = [];
  let recentCursor: string | undefined;
  for (let page = 0; page < 5 && recentEvents.length < 12; page += 1) {
    const recentPage = await store.events({
      ...(recentCursor ? { afterCursor: recentCursor } : {}),
      limit: 100,
      order: "desc",
    }, owner);
    recentEvents.push(...recentPage.events.filter((event) =>
      !isSmokeEvent(event) && !JOB_ACTIONS.has(event.action)));
    if (!recentPage.hasMore || !recentPage.nextCursor) break;
    recentCursor = recentPage.nextCursor;
  }
  recentEvents.splice(12);

  const statsNow = new Date();
  const vitalityResult = classifyGraphVitality(snapshot.nodes, snapshot.edges, lintReport.findings, statsNow);

  return context.json({
    totals: {
      nodes: snapshot.nodes.length,
      edges: snapshot.edges.length,
      views: snapshot.views?.length ?? 0,
      events: eventStats.total,
      // The rollup covers the whole log now; nothing is dropped for size.
      eventsTruncated: false,
      ingests: eventStats.actions.find((row) => row.key === "ingest")?.count ?? 0,
      totalRecalls: snapshot.nodes.reduce((sum, node) => sum + node.accessCount, 0),
    },
    nodeTypes: countBy(snapshot.nodes, (node) => node.type),
    predicates: countBy(snapshot.edges, (edge) => edge.predicate),
    actions: eventStats.actions,
    eventsPerDay: eventStats.perDay,
    // The timeline's subject. Sources are the second series beside it, not the
    // chart: a person writes atoms daily and ingests a document rarely, so a
    // chart of sources alone reads as a broken chart on a growing graph.
    memoriesPerDay: memoryDays,
    sourcesPerDay: sourceDays.byDocumentDate,
    sourcesIngestedPerDay: sourceDays.byIngestDate,
    topAccessed,
    recentEvents,
    jobs: countBy(jobList, (job) => job.status),
    // The last self-test the worker ran: which notes the graph could not find
    // when asked about them in their own words. Read off the job it already
    // fetched rather than probed here — a self-test is 20 recalls, which is a
    // background job's work, never a dashboard request's.
    selfTest: latestSelfTest,
    lint: {
      summary: lintReport.summary,
      findings: lintReport.findings.slice(0, 8),
    },
    vitality: vitalityResult.summary,
    compositionSwarm: buildCompositionSwarm(memoryTimestamps, statsNow),
    vitalitySwarm: buildVitalitySwarm(vitalityResult.byNodeId),
    leaderboard,
  });
});

app.get("/v1/leaderboard", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const scope = dashboardScope(auth, context.req.query("scope"), ["mine", "team"]);
  if (scope instanceof Response) return scope;
  const owner = scope.team ?? scope.own;
  const rawDays = context.req.query("days");
  const parsedDays = rawDays ? Number(rawDays) : undefined;
  const days =
    parsedDays !== undefined && Number.isFinite(parsedDays) && parsedDays >= 1
      ? Math.min(365, Math.round(parsedDays))
      : 30;
  const rawLimit = context.req.query("limit");
  const parsedLimit = rawLimit ? Number(rawLimit) : undefined;
  const limit =
    parsedLimit !== undefined && Number.isFinite(parsedLimit) && parsedLimit >= 1
      ? Math.min(20, Math.round(parsedLimit))
      : 8;
  const entries = await store.leaderboard(owner, {
    mode: scope.choice === "team" ? "team" : "agents",
    days,
    limit,
  });
  return context.json({ scope: scope.choice, days, entries });
});

// Core memory routes (/v1/search, /v1/read, /v1/neighborhood, /v1/recall,
// /v1/link, /v1/invalidate-edge, /v1/remember, /v1/forget) are mounted from
// src/routes/memory.ts above.

app.post("/v1/document", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), readDocumentInputSchema);
  const document = await store.readDocument(input, operationContextFromAuth(auth));
  if (!document) return context.json({ error: "Document not found" }, 404);
  return context.json({ document });
});

app.post("/v1/source", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), readSourceInputSchema);
  const source = await store.readSource(input, operationContextFromAuth(auth));
  if (!source) return context.json({ error: "Source not found" }, 404);
  return context.json({ source });
});

app.post("/v1/sources/list", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  // An admin token reads every graph unless it names one: listing them all is never what a caller means.
  if (isAdminCaller(auth) && !auth.superuser && !auth.spaceSlug) {
    return context.json({ error: "space_required", message: "Name the graph to list with X-Trove-Space." }, 400);
  }
  const input = await parseJsonOrThrow(context.req.json(), listSourcesInputSchema);
  const after = input.cursor === undefined ? null : decodeSourceCursor(input.cursor);
  if (input.cursor !== undefined && !after) {
    return context.json({ error: "invalid_input", message: "cursor is not one a previous page returned." }, 400);
  }
  return context.json(
    await store.listSources({ metadata: input.metadata, limit: input.limit, after }, operationContextFromAuth(auth)),
  );
});

const MAX_DIRECT_UPLOAD_BYTES = 15 * MB;

function readOptionalFormString(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

// Direct multipart document/media upload: works with or without R2 configured.
// Extracts text from PDF, DOCX, PPTX, PPT, XLSX, TXT, and MD in pure JS, or
// falls back to vision/caption/metadata for images and audio.
app.post("/v1/sources/upload", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:ingest"]);
  if (auth instanceof Response) return auth;
  enforceRateLimit(auth, "ingest");
  return uploadSource(context, auth, null);
});

// The caller's own id for a source: PUT creates or replaces it, DELETE removes it.
app.put("/v1/sources/:externalId/file", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:ingest"]);
  if (auth instanceof Response) return auth;
  enforceRateLimit(auth, "ingest");
  const externalId = parseExternalId(context.req.param("externalId"));
  if (!externalId) return invalidExternalId(context);
  return uploadSource(context, auth, externalId);
});

app.put("/v1/sources/:externalId", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:ingest"]);
  if (auth instanceof Response) return auth;
  enforceRateLimit(auth, "ingest");
  const externalId = parseExternalId(context.req.param("externalId"));
  if (!externalId) return invalidExternalId(context);
  const input = await parseJsonOrThrow(context.req.json(), upsertSourceInputSchema);
  const key = idempotencyKeyFrom(context, input.idempotencyKey);
  if (key instanceof Response) return key;
  const { idempotencyKey: _key, ...ingestInput } = input;
  const op = operationContextFromAuth(auth);
  return idempotentWrite(context, op, "upsert_source", key, hashRequest({ externalId, ...ingestInput }), async () => {
    const importBytes = Buffer.byteLength(ingestInput.contentText, "utf8");
    await assertRoomToWrite(auth, { space: ingestInput.space, revises: false, importBytes });
    const result = await upsertSource(store, externalId, ingestInput, op);
    if (result.outcome !== "unchanged") recordImportAdded(auth, ingestInput.space, importBytes);
    return { status: result.outcome === "created" ? 201 : 200, body: result };
  });
});

app.delete("/v1/sources/:externalId", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:ingest"]);
  if (auth instanceof Response) return auth;
  enforceRateLimit(auth, "write");
  const externalId = parseExternalId(context.req.param("externalId"));
  if (!externalId) return invalidExternalId(context);
  const rawSpace = context.req.query("space");
  const space = rawSpace === undefined ? undefined : writeSpaceSchema.safeParse(rawSpace).data;
  if (rawSpace !== undefined && !space) {
    return context.json({ error: "invalid_input", message: "space must be \"mine\" or \"team\"." }, 400);
  }
  const key = idempotencyKeyFrom(context, undefined);
  if (key instanceof Response) return key;
  const op = operationContextFromAuth(auth);
  return idempotentWrite(context, op, "delete_source", key, hashRequest({ externalId, space }), async () => ({
    status: 200,
    body: await deleteSourceByExternalId(store, externalId, space, op),
  }));
});

/** A caller's source id: 1–200 characters of letters, digits and . _ : @ - */
function parseExternalId(raw: string): string | null {
  const decoded = decodeURIComponent(raw);
  return /^[A-Za-z0-9._:@-]{1,200}$/.test(decoded) ? decoded : null;
}

function invalidExternalId(context: HonoContext): Response {
  return context.json({
    error: "invalid_external_id",
    message: "externalId must be 1-200 characters of letters, digits, '.', '_', ':', '@' or '-'.",
  }, 400);
}

/** The `Idempotency-Key` header, else a body field; a 400 when it is malformed. */
function idempotencyKeyFrom(context: HonoContext, fromBody: string | undefined): string | undefined | Response {
  const key = context.req.header("idempotency-key")?.trim() || fromBody?.trim() || undefined;
  if (key !== undefined && key.length > 128) {
    return context.json({ error: "invalid_input", message: "Idempotency-Key must be at most 128 characters." }, 400);
  }
  return key;
}

function hashRequest(value: unknown): string {
  return createHash("sha256").update(JSON.stringify(value)).digest("hex");
}

/**
 * Runs a write once per Idempotency-Key: a repeat with the same request gets the
 * first answer back (with `Idempotent-Replayed: true`); the same key with a
 * different request is a 409. Only successful answers are kept, so a failed
 * write can be retried under its key.
 */
async function idempotentWrite(
  context: HonoContext,
  op: GraphOperationContext | undefined,
  operation: string,
  key: string | undefined,
  requestHash: string,
  run: () => Promise<{ status: 200 | 201; body: unknown }>,
): Promise<Response> {
  if (!key) {
    const { status, body } = await run();
    return context.json(body, status);
  }
  const ownerId = op?.ownerId ?? null;
  const cached = await receiptStore.getIdempotentResult<{ requestHash: string; status: 200 | 201; body: unknown }>(
    ownerId,
    operation,
    key,
  );
  if (cached) {
    if (cached.requestHash !== requestHash) {
      return context.json({
        error: "idempotency_conflict",
        message: "This Idempotency-Key was already used for a different request.",
      }, 409);
    }
    context.header("Idempotent-Replayed", "true");
    return context.json(cached.body, cached.status);
  }
  const { status, body } = await run();
  await receiptStore.saveIdempotentResult(ownerId, operation, key, { requestHash, status, body });
  return context.json(body, status);
}

async function uploadSource(context: HonoContext, auth: AuthContext, externalId: string | null): Promise<Response> {
  let formData: FormData;
  try {
    formData = await context.req.formData();
  } catch {
    return context.json({ error: "invalid_input", message: "Request body must be multipart/form-data." }, 400);
  }

  const rawFile = formData.get("file");
  if (!rawFile || typeof rawFile === "string" || typeof rawFile.arrayBuffer !== "function") {
    return context.json({ error: "invalid_input", message: "Missing required multipart file field \"file\"." }, 400);
  }

  const filename = (typeof rawFile.name === "string" && rawFile.name.trim()) ? rawFile.name.trim() : "upload";
  if (rawFile.size <= 0) {
    return context.json({ error: "invalid_input", message: "Uploaded file must not be empty." }, 400);
  }
  if (rawFile.size > MAX_DIRECT_UPLOAD_BYTES) {
    return context.json({ error: "payload_too_large", message: "Uploaded file exceeds the 15 MB limit." }, 413);
  }

  const rawTitle = readOptionalFormString(formData.get("title"));
  const title = (rawTitle ?? filename).slice(0, 300);
  const uri = readOptionalFormString(formData.get("uri"));
  const caption = readOptionalFormString(formData.get("caption"));
  if (caption && caption.length > 4000) {
    return context.json({ error: "invalid_input", message: "caption must be at most 4000 characters." }, 400);
  }
  const contentText = readOptionalFormString(formData.get("contentText"));

  const rawSpace = readOptionalFormString(formData.get("space"));
  let space: "mine" | "team" | undefined;
  if (rawSpace !== undefined) {
    const parsedSpace = writeSpaceSchema.safeParse(rawSpace);
    if (!parsedSpace.success) {
      return context.json({ error: "invalid_input", message: "space must be \"mine\" or \"team\"." }, 400);
    }
    space = parsedSpace.data;
  }

  let metadata: Record<string, unknown> = {};
  const rawMetadata = readOptionalFormString(formData.get("metadata"));
  if (rawMetadata !== undefined) {
    let parsedMeta: unknown;
    try {
      parsedMeta = JSON.parse(rawMetadata);
    } catch {
      return context.json({ error: "invalid_input", message: "metadata must be a valid JSON object string." }, 400);
    }
    if (typeof parsedMeta !== "object" || parsedMeta === null || Array.isArray(parsedMeta)) {
      return context.json({ error: "invalid_input", message: "metadata must be a JSON object." }, 400);
    }
    metadata = parsedMeta as Record<string, unknown>;
  }

  const mimeType = normalizeUploadMime(rawFile.type, filename);
  const sourceKind = sourceKindForMime(mimeType, filename);
  if (!mimeType || !sourceKind) {
    return context.json({
      error: "unsupported_media_type",
      message: `Unsupported media type "${rawFile.type || "unknown"}" for "${filename}". Supported formats: PDF, DOCX, PPTX, PPT, XLSX, TXT, MD, CSV, JSON, PNG, JPEG, WebP, GIF, and audio.`,
    }, 400);
  }

  const bytes = new Uint8Array(await rawFile.arrayBuffer());
  if (bytes.byteLength === 0) {
    return context.json({ error: "invalid_input", message: "Uploaded file must not be empty." }, 400);
  }
  if (bytes.byteLength > MAX_DIRECT_UPLOAD_BYTES) {
    return context.json({ error: "payload_too_large", message: "Uploaded file exceeds the 15 MB limit." }, 413);
  }

  const op = operationContextFromAuth(auth);
  const key = idempotencyKeyFrom(context, readOptionalFormString(formData.get("idempotencyKey")));
  if (key instanceof Response) return key;
  const requestHash = hashRequest({
    externalId,
    file: createHash("sha256").update(bytes).digest("hex"),
    filename,
    mimeType,
    title,
    uri,
    caption,
    contentText,
    space,
    metadata,
  });
  try {
    return await idempotentWrite(context, op, externalId ? "upsert_source_file" : "upload_source", key, requestHash, () =>
      storeUpload({ auth, op, externalId, bytes, filename, mimeType, sourceKind, title, uri, caption, contentText, space, metadata }));
  } catch (error) {
    if (error instanceof DocumentExtractionError) {
      return context.json({ error: error.code, message: error.message }, 422);
    }
    throw error;
  }
}

/** Extract an uploaded file's text and store it as a source (new, or under the caller's id). */
async function storeUpload(upload: {
  auth: AuthContext;
  op: ReturnType<typeof operationContextFromAuth>;
  externalId: string | null;
  bytes: Uint8Array;
  filename: string;
  mimeType: string;
  sourceKind: IngestInput["kind"];
  title: string;
  uri: string | undefined;
  caption: string | undefined;
  contentText: string | undefined;
  space: "mine" | "team" | undefined;
  metadata: Record<string, unknown>;
}): Promise<{ status: 200 | 201; body: unknown }> {
  const { auth, op, externalId, bytes, filename, mimeType, sourceKind, title, uri, caption, contentText, space, metadata } = upload;
  const targetOwnerId = resolveUploadOwnerId(op, space);
  const quota = await assertRoomForMediaUpload(auth, { space, byteSize: bytes.byteLength });

  let uploadedObjectKey: string | undefined;
  let storageUri: string | undefined;
  let signedGetUrl: string | undefined;
  if (blobConfig) {
    const uploadId = randomUUID();
    const objectKey = buildObjectKey(targetOwnerId, uploadId, filename);
    await putObject(blobConfig, { key: objectKey, bytes, contentType: mimeType });
    uploadedObjectKey = objectKey;
    storageUri = formatStorageUri(blobConfig.bucket, objectKey);
    if (mimeType.startsWith("image/") && !contentText) {
      signedGetUrl = presignGetUrl(blobConfig, { key: objectKey, expiresSeconds: 180 });
    }
  }

  try {
    let extracted: ExtractedMediaText;
    if (!contentText && detectDocumentFormat({ filename, mimeType })) {
      const doc = await extractDocumentText(bytes, { filename, mimeType });
      const trimmed = doc.text.trim();
      if (trimmed.length > 0) {
        extracted = {
          text: caption ? `${caption}\n\n${trimmed}` : trimmed,
          extraction: "document",
          document: {
            format: doc.format,
            mimeType: doc.mimeType,
            method: doc.method,
            ...(doc.pageCount !== undefined ? { pageCount: doc.pageCount } : {}),
            ...(doc.slideCount !== undefined ? { slideCount: doc.slideCount } : {}),
            ...(doc.sheetCount !== undefined ? { sheetCount: doc.sheetCount } : {}),
          },
        };
      } else {
        extracted = await extractMediaText({
          title,
          mimeType,
          byteSize: bytes.byteLength,
          objectKey: uploadedObjectKey ?? filename,
          filename,
          caption,
        });
      }
    } else {
      extracted = await extractMediaText({
        title,
        mimeType,
        byteSize: bytes.byteLength,
        objectKey: uploadedObjectKey ?? filename,
        filename,
        bytes,
        contentText,
        caption,
        signedGetUrl,
      });
    }

    assertNoSecretsInTeamMedia(space, title, extracted.text);

    const sourceInput: IngestInput = {
      kind: sourceKind,
      title,
      ...(uri ? { uri } : {}),
      contentText: extracted.text,
      metadata: {
        ...metadata,
        ...(metadata.filename === undefined ? { filename } : {}),
        mediaExtraction: extracted.extraction,
        ...(extracted.document ? { documentExtraction: extracted.document } : {}),
        ...(caption ? { caption } : {}),
      },
      ...(space ? { space } : {}),
      ...(storageUri ? { storageUri } : {}),
      mimeType,
      byteSize: bytes.byteLength,
    };
    const result = externalId
      ? await upsertSource(store, externalId, sourceInput, op)
      : { ...(await ingest(store, sourceInput, op)), outcome: "created" as const };

    if (quota && billingStore && auth.identity) {
      billingStore.noteStorageAdded(quota.ownerId, bytes.byteLength);
      const mediaIngests = await billingStore.recordMediaIngest(quota.ownerId, quota.period);
      void lifecycle.usageMoved(
        { id: auth.identity.userId, email: auth.identity.email },
        quota.plan,
        "media_ingests",
        mediaIngests,
        quota.period,
      );
    }

    publishLiveEvent(liveOwnerForOperation(op, space), {
      type: "ingest",
      actorId: auth.actorId,
      nodeIds: [],
      title: result.source.title,
      count: result.textUnits.length,
    });

    return {
      status: result.outcome === "created" ? 201 : 200,
      body: {
        source: result.source,
        textUnits: result.textUnits,
        ...("suggestedHubs" in result && result.suggestedHubs ? { suggestedHubs: result.suggestedHubs } : {}),
        ...(externalId ? { externalId, outcome: result.outcome } : {}),
        extraction: extracted.extraction,
        document: extracted.document ?? null,
      },
    };
  } catch (error) {
    if (uploadedObjectKey && blobConfig) {
      await deleteObject(blobConfig, uploadedObjectKey).catch(() => {});
    }
    throw error;
  }
}

// Step 1 of multimodal upload: validate MIME + quotas and return a SigV4 PUT URL.
app.post("/v1/sources/upload-url", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:ingest"]);
  if (auth instanceof Response) return auth;
  enforceRateLimit(auth, "ingest");
  const input = await parseJsonOrThrow(context.req.json(), uploadUrlInputSchema);
  const mimeType = normalizeUploadMime(input.mimeType, input.filename);
  if (!mimeType || !sourceKindForMime(mimeType, input.filename)) {
    return context.json({
      error: "unsupported_mime_type",
      message: `Unsupported media type "${input.mimeType}". Upload an image (PNG/JPEG/WebP/GIF), PDF, Office document (DOCX/PPTX/PPT/XLSX), audio, or Markdown/text/JSON/CSV file.`,
    }, 400);
  }
  if (!blobConfig) {
    return context.json({
      error: "storage_not_configured",
      message: "Object storage (Cloudflare R2) is not configured on this server.",
    }, 501);
  }
  const op = operationContextFromAuth(auth);
  const targetOwnerId = resolveUploadOwnerId(op, input.space);
  await assertRoomForMediaUpload(auth, { space: input.space, byteSize: input.byteSize });

  const uploadId = randomUUID();
  const objectKey = buildObjectKey(targetOwnerId, uploadId, input.filename);
  const storageUri = formatStorageUri(blobConfig.bucket, objectKey);
  const expiresInSeconds = 600;
  const uploadUrl = presignPutUrl(blobConfig, {
    key: objectKey,
    contentType: mimeType,
    contentLength: input.byteSize,
    expiresSeconds: expiresInSeconds,
  });

  return context.json({
    uploadId,
    objectKey,
    storageUri,
    uploadUrl,
    expiresInSeconds,
    requiredHeaders: {
      "Content-Type": mimeType,
      "Content-Length": String(input.byteSize),
    },
  });
});

// Step 2 of multimodal upload: verify real bytes in R2, extract searchable text,
// scan for secrets on team writes, and persist the Layer 1 source + text units.
app.post("/v1/sources/finalize", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:ingest"]);
  if (auth instanceof Response) return auth;
  enforceRateLimit(auth, "ingest");
  const input = await parseJsonOrThrow(context.req.json(), finalizeSourceInputSchema);
  const resolvedFilename = resolveFinalizeFilename({
    objectKey: input.objectKey,
    filename: input.filename,
    metadata: input.metadata,
  });
  const mimeType = normalizeUploadMime(input.mimeType, resolvedFilename);
  const mediaKind = sourceKindForMime(mimeType, resolvedFilename);
  if (!mimeType || !mediaKind) {
    return context.json({
      error: "unsupported_mime_type",
      message: `Unsupported media type "${input.mimeType}".`,
    }, 400);
  }
  if (!blobConfig) {
    return context.json({
      error: "storage_not_configured",
      message: "Object storage (Cloudflare R2) is not configured on this server.",
    }, 501);
  }

  const op = operationContextFromAuth(auth);
  const targetOwnerId = resolveUploadOwnerId(op, input.space);
  if (!isValidObjectKeyForOwner(input.objectKey, targetOwnerId)) {
    return context.json({
      error: "forbidden_object_key",
      message: "Object key does not belong to the target space.",
    }, 403);
  }

  const head = await headObject(blobConfig, input.objectKey);
  if (!head.exists) {
    return context.json({
      error: "upload_not_found",
      message: "Uploaded object was not found in storage. Request a new upload URL and upload the file first.",
    }, 404);
  }
  const actualBytes = head.contentLength ?? 0;

  let quota: Awaited<ReturnType<typeof assertRoomForMediaUpload>>;
  try {
    quota = await assertRoomForMediaUpload(auth, { space: input.space, byteSize: actualBytes });
  } catch (error) {
    await deleteObject(blobConfig, input.objectKey).catch(() => {});
    throw error;
  }

  let documentBytes: Uint8Array | undefined;
  if (!input.contentText && detectDocumentFormat({ filename: resolvedFilename, mimeType })) {
    try {
      const fetched = await getObjectBytes(blobConfig, input.objectKey, { maxBytes: MAX_DIRECT_UPLOAD_BYTES });
      if (fetched) documentBytes = fetched;
    } catch {
      // Fail open: if reading bytes from R2 fails, extractMediaText falls back to caption/metadata.
    }
  }

  const signedGetUrl = mimeType.startsWith("image/") && !input.contentText
    ? presignGetUrl(blobConfig, { key: input.objectKey, expiresSeconds: 180 })
    : undefined;
  const extracted = await extractMediaText({
    title: input.title,
    mimeType,
    byteSize: actualBytes,
    objectKey: input.objectKey,
    filename: resolvedFilename,
    bytes: documentBytes,
    contentText: input.contentText,
    caption: input.caption,
    signedGetUrl,
  });

  try {
    assertNoSecretsInTeamMedia(input.space, input.title, extracted.text);
    const result = await ingest(store, {
      kind: mediaKind,
      title: input.title,
      ...(input.uri ? { uri: input.uri } : {}),
      contentText: extracted.text,
      metadata: {
        ...input.metadata,
        ...(resolvedFilename !== undefined && input.metadata.filename === undefined
          ? { filename: resolvedFilename }
          : {}),
        mediaExtraction: extracted.extraction,
        ...(extracted.document ? { documentExtraction: extracted.document } : {}),
        ...(input.caption ? { caption: input.caption } : {}),
      },
      ...(input.space ? { space: input.space } : {}),
      storageUri: formatStorageUri(blobConfig.bucket, input.objectKey),
      mimeType,
      byteSize: actualBytes,
    }, op);

    if (quota && billingStore && auth.identity) {
      billingStore.noteStorageAdded(quota.ownerId, actualBytes);
      const mediaIngests = await billingStore.recordMediaIngest(quota.ownerId, quota.period);
      void lifecycle.usageMoved(
        { id: auth.identity.userId, email: auth.identity.email },
        quota.plan,
        "media_ingests",
        mediaIngests,
        quota.period,
      );
    }

    publishLiveEvent(liveOwnerForOperation(op, input.space), {
      type: "ingest",
      actorId: auth.actorId,
      nodeIds: [],
      title: result.source.title,
      count: result.textUnits.length,
    });
    return context.json(result, 201);
  } catch (error) {
    if (error instanceof TeamSpaceError) {
      await deleteObject(blobConfig, input.objectKey).catch(() => {});
    }
    throw error;
  }
});

// Lazy signed GET delivery for binary sources (5-minute expiry).
app.get("/v1/sources/:id/asset", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const idParsed = sourceAssetIdParamSchema.safeParse(context.req.param("id"));
  if (!idParsed.success) {
    return context.json({ error: "invalid_input", message: "Source id must be a valid UUID." }, 400);
  }
  const source = await store.readSource({ sourceId: idParsed.data }, operationContextFromAuth(auth));
  if (!source || !source.storageUri) {
    return context.json({ error: "asset_not_found", message: "Binary asset not found for this source." }, 404);
  }
  if (!blobConfig) {
    return context.json({
      error: "storage_not_configured",
      message: "Object storage (Cloudflare R2) is not configured on this server.",
    }, 501);
  }
  const parsed = parseStorageUri(source.storageUri);
  if (!parsed) {
    return context.json({ error: "asset_not_found", message: "Binary asset location is invalid." }, 404);
  }
  const expiresInSeconds = 300;
  const url = presignGetUrl({ ...blobConfig, bucket: parsed.bucket }, { key: parsed.key, expiresSeconds: expiresInSeconds });
  return context.json({
    sourceId: source.id,
    title: source.title,
    mimeType: source.mimeType ?? "application/octet-stream",
    byteSize: source.byteSize ?? null,
    url,
    expiresInSeconds,
  });
});

// The dashboard's graph chat. The same read scope and the same owner scoping as
// /v1/recall, because it IS a recall — narrated. The response is a Server-Sent
// Event stream of the traversal as it happens, then the answer's tokens, then
// the citations. A zod failure still lands on app.onError as a 400: the body is
// parsed before any Response is constructed.
app.post("/v1/graph-chat", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), graphChatInputSchema);
  if (chatModel) await assertRoomToChat(auth);
  await assertRoomToRecall(auth);
  return graphChatResponse(store, input, operationContextFromAuth(auth), {
    model: chatModel,
    // A closed tab must abort the model call, not leave it streaming to nobody.
    signal: context.req.raw.signal,
  });
});

app.post("/v1/ingest", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:ingest"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), ingestInputSchema);
  const importBytes = Buffer.byteLength(input.contentText, "utf8");
  await assertRoomToWrite(auth, { space: input.space, revises: false, importBytes });
  const op = operationContextFromAuth(auth);
  const result = await service.ingest(
    input,
    op,
    input.idempotencyKey ? { idempotencyKey: input.idempotencyKey } : undefined,
  );
  recordImportAdded(auth, input.space, importBytes);
  return context.json(result, 201);
});

app.post("/v1/capture", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:capture"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), captureInputSchema);
  await assertRoomToWrite(auth, { revises: false });
  const op = operationContextFromAuth(auth);
  const node = await store.capture(input, op);
  publishLiveEvent(liveOwnerForOperation(op), {
    type: "capture",
    actorId: auth.actorId,
    nodeIds: [node.id],
    title: node.title,
  });
  return context.json({ node }, 201);
});

app.post("/v1/grep", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), grepInputSchema);
  return context.json(await store.grep(input, operationContextFromAuth(auth)));
});

app.post("/v1/shareable", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  if (!store.shareable) return context.json({ error: "teams_need_postgres" }, 501);
  const input = await parseJsonOrThrow(context.req.json(), shareableInputSchema);
  return context.json(await store.shareable(input, operationContextFromAuth(auth)));
});

for (const action of ["share", "unshare"] as const) {
  app.post(`/v1/${action}`, async (context) => {
    const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:capture"]);
    if (auth instanceof Response) return auth;
    const move = store[action];
    if (!move) return context.json({ error: "teams_need_postgres" }, 501);
    const input = await parseJsonOrThrow(context.req.json(), shareInputSchema);
    return context.json(await move.call(store, input, operationContextFromAuth(auth)));
  });
}

app.post("/v1/annotate", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:update"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), annotateInputSchema);
  return context.json({ annotation: await store.annotate(input, operationContextFromAuth(auth)) }, 201);
});

app.post("/v1/update", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:update"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), updateInputSchema);
  const op = operationContextFromAuth(auth);
  const result = await store.update(input, op);
  if (!result) return context.json({ error: "Node not found" }, 404);
  if ("conflict" in result) return context.json(result, 409);
  publishLiveEvent(liveOwnerForOperation(op), {
    type: "update",
    actorId: auth.actorId,
    nodeIds: [result.id],
    title: result.title,
  });
  return context.json({ node: result });
});

app.post("/v1/project", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), projectInputSchema);
  const result = await store.project(input, operationContextFromAuth(auth));
  if (!result) return context.json({ error: "Node not found" }, 404);
  return context.json(result);
});

// Deterministic, zero-LLM Morning Briefing for the caller's graph.
app.get("/v1/briefing", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const scope = dashboardScope(auth, context.req.query("scope"), ["mine", "team"]);
  if (scope instanceof Response) return scope;
  const rawWindow = context.req.query("windowHours");
  const parsedWindow = rawWindow ? Number(rawWindow) : undefined;
  const windowHours =
    parsedWindow !== undefined && Number.isFinite(parsedWindow) && parsedWindow >= 1
      ? Math.min(720, Math.round(parsedWindow))
      : undefined;
  const owner = scope.team ?? scope.own;
  return context.json(
    await buildMorningBriefing(store, owner, windowHours !== undefined ? { windowHours } : {}),
  );
});

// Compiled Living Topic Brief (cached by neighborhood source_fingerprint).
app.get("/v1/briefs/:slug", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const scope = dashboardScope(auth, context.req.query("scope"), ["mine", "team"]);
  if (scope instanceof Response) return scope;
  const owner = scope.team ?? scope.own;
  const brief = await buildTopicBrief(store, context.req.param("slug"), owner);
  if (!brief) return context.json({ error: "Topic brief not found" }, 404);
  return context.json(brief);
});

// Session-start memory index. `?format=text` returns the markdown alone, so a
// SessionStart hook can print it straight into the agent's context.
app.get("/v1/index", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const index = await buildMemoryIndex(store, operationContextFromAuth(auth));
  if (context.req.query("format") === "text") {
    return context.body(index.text, 200, { "content-type": "text/markdown; charset=utf-8" });
  }
  return context.json(index);
});

app.get("/v1/lint", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  return context.json(await store.lint(operationContextFromAuth(auth)));
});

// Operator surface, like the MCP `jobs` tool: results carry lint findings and
// reconcile candidates, and the list is owner-scoped besides.
app.get("/v1/jobs", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:admin"]);
  if (auth instanceof Response) return auth;
  const input = listJobsInputSchema.parse({
    status: context.req.query("status"),
    kind: context.req.query("kind"),
    limit: context.req.query("limit") ? Number(context.req.query("limit")) : undefined,
  });
  return context.json({ jobs: await store.jobs(input, operationContextFromAuth(auth)) });
});

app.get("/v1/views", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const input = listViewsInputSchema.parse({
    query: context.req.query("query") || undefined,
    limit: context.req.query("limit") ? Number(context.req.query("limit")) : undefined,
  });
  return context.json({ views: await store.views(input, operationContextFromAuth(auth)) });
});

app.post("/v1/views/read", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), readViewInputSchema);
  const view = await store.readView(input, operationContextFromAuth(auth));
  if (!view) return context.json({ error: "View not found" }, 404);
  return context.json({ view });
});

app.post("/v1/views", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:update"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), createViewInputSchema);
  try {
    return context.json({ view: await store.createView(input, operationContextFromAuth(auth)) }, 201);
  } catch (error) {
    if (error instanceof Error && error.message === "View root node could not be resolved.") {
      return context.json({ error: "invalid_view_root", message: error.message }, 400);
    }
    throw error;
  }
});

app.post("/v1/views/delete", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:update"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), deleteViewInputSchema);
  const result = await store.deleteView(input, operationContextFromAuth(auth));
  if (!result.deleted) return context.json({ error: "View not found" }, 404);
  return context.json(result);
});

app.post("/v1/jobs", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:admin"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), enqueueJobInputSchema);
  const operation = operationContextFromAuth(auth);
  return context.json({ job: await store.enqueueJob(scopeEnqueueInput(input, ownerScope(operation)), operation) }, 201);
});

app.post("/v1/jobs/run", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:admin"]);
  if (auth instanceof Response) return auth;
  const input = await parseJsonOrThrow(context.req.json(), runJobInputSchema);
  const job = await store.runJob(input, operationContextFromAuth(auth));
  if (!job) return context.json({ job: null, message: "No pending job available." });
  return context.json({ job });
});

app.get("/v1/export/obsidian", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:export"]);
  if (auth instanceof Response) return auth;
  const owner = operationContextFromAuth(auth);
  return context.json(buildObsidianVaultExport(
    await store.exportMarkdown(owner),
    await store.timeline(owner),
    await store.exportGraph(owner),
  ));
});

// ---- Identity, per-user API keys, admin ----------------------------------

// Who am I? Passes with zero scopes so waitlisted users can see their status.
app.get("/v1/me", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  // Trigger the one-time first-sign-in welcome email for newly active users.
  if (
    loops
    && userStore
    && auth.identity?.status === "active"
    && auth.identity.email
    && !auth.impersonating
    && !welcomedUsers.has(auth.identity.userId)
  ) {
    const userId = auth.identity.userId;
    const origin = requestOrigin(context.req.url, context.req.raw.headers);
    void (async () => {
      const user = await userStore.userById(userId);
      if (!user || user.status !== "active") return;
      if (user.welcomeEmailSentAt) {
        markWelcomedInMemory(user.id);
        return;
      }
      let planName = "Free";
      if (billingStore) {
        const account = await billingStore.account(user.id);
        if (isFoundingFreeActive(account)) planName = "Founding Pro";
        else if (effectivePlan(account) === "pro") planName = "Pro";
      }
      const result = await notifyFirstSignIn(
        { user, planName },
        { config: loops, ledger: userStore, appUrl: origin },
      );
      if (result.ok) markWelcomedInMemory(user.id);
    })().catch((error) => {
      console.error("[loops] first_sign_in error:", error instanceof Error ? error.message : error);
    });
  }
  return context.json({
    actorId: auth.actorId,
    mode: auth.mode,
    scopes: auth.scopes,
    identity: auth.identity ?? null,
    // The tenant this caller's credentials act in (the dashboard's active Clerk org, else personal).
    tenantId: auth.tenantId ?? null,
    // Whether the active tenant has a shared space this caller can read (the dashboard's Team scope).
    hasTeam: (auth.sharedOwnerIds?.length ?? 0) > 0,
    // The Clerk organization behind that team, so the dashboard's switcher can show the one in use.
    teamOrgId: auth.teamOrgId ?? null,
    // Targeted or pinned `<org>/<graph>` space slug, when acting inside an isolated graph space.
    spaceSlug: auth.spaceSlug ?? null,
    // Space UUID when authenticated with a space-pinned `trove_*` API key.
    pinnedSpaceId: auth.pinnedSpaceId ?? null,
    // Set while an admin is viewing Trove as someone else; the dashboard shows
    // this account's graph and keys, and offers the way back.
    impersonating: auth.impersonating ?? null,
  });
});

app.put("/v1/me/communications", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireIdentity(auth);
  if (identity instanceof Response) return identity;
  if (auth.impersonating) {
    return context.json({ error: "impersonating", message: "Stop viewing as another account first." }, 400);
  }
  const input = await parseJsonOrThrow(context.req.json(), updateCommunicationsInputSchema);
  await userStore!.setDigestOptOut(identity.userId, input.digestOptOut);
  return context.json({ digestOptOut: input.digestOptOut });
});

app.get("/v1/keys", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireIdentity(auth);
  if (identity instanceof Response) return identity;
  // Admins also see the env-configured service tokens (masked) so agent
  // credentials aren't invisible infrastructure.
  const serviceTokens = identity.role === "admin" ? listServiceTokenSummaries() : [];
  return context.json({ keys: await userStore!.listApiKeys(identity.userId), serviceTokens });
});

app.post("/v1/keys", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireIdentity(auth);
  if (identity instanceof Response) return identity;
  enforceRateLimit(auth, "keys");
  if (identity.status !== "active") {
    return context.json({ error: "waitlisted", message: "Your account is on the waitlist." }, 403);
  }
  const input = await parseJsonOrThrow(context.req.json(), createKeyInputSchema);
  const key: ApiKeySummary = await userStore!.createApiKey(identity.userId, input);
  return context.json({ key, secret: key.secret }, 201);
});

app.delete("/v1/keys/:id", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireIdentity(auth);
  if (identity instanceof Response) return identity;
  const revoked = await userStore!.revokeApiKey(identity.userId, context.req.param("id"));
  return context.json({ revoked });
});

// ---- plans and billing (src/billing.ts, docs/billing.md) --------------------

// The caller's plan and how much of it they use. Answers on self-hosted
// instances too, with enabled: false, so the dashboard can hide the panel.
app.get("/v1/billing", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireIdentity(auth);
  if (identity instanceof Response) return identity;
  if (!billingStore) return context.json({ enabled: false, plans: Object.values(PLANS) });
  const ownerId = auth.ownerId ?? identity.userId;
  const periodYm = utcPeriodYm();
  const [account, allPlans, notes, importedBytes, storageBytes, recalls, chats, mediaIngests] = await Promise.all([
    billingStore.account(identity.userId),
    billingStore.plans(),
    billingStore.liveNotes(ownerId, { fresh: true }),
    billingStore.importedBytes(ownerId, { fresh: true }),
    billingStore.storageBytes(ownerId, { fresh: true }),
    billingStore.monthlyRecalls(ownerId, periodYm),
    billingStore.monthlyChats(ownerId, periodYm),
    billingStore.monthlyMediaIngests(ownerId, periodYm),
  ]);
  const planId = effectivePlan(account);
  const resolvedPlan = resolvePlanLimits(allPlans[planId], account?.limitOverrides);
  return context.json({
    enabled: true,
    plan: planId,
    status: account?.status ?? "none",
    founding: isFoundingMember(account),
    foundingFreeActive: isFoundingFreeActive(account),
    foundingEndsAt: account?.foundingEndsAt ?? null,
    foundingPriceUsdMonthly: FOUNDING_PRICE_USD_MONTHLY,
    hasAnnualCheckout: Boolean(billing?.proAnnualProductId),
    usage: {
      notes,
      limit: resolvedPlan.noteLimit,
      importedBytes,
      importBytesLimit: resolvedPlan.importBytesLimit,
      storageBytes,
      storageBytesLimit: resolvedPlan.storageBytesLimit,
      recalls,
      recallLimit: resolvedPlan.monthlyRecallLimit,
      chats,
      chatLimit: resolvedPlan.monthlyChatLimit,
      mediaIngests,
      mediaIngestLimit: resolvedPlan.monthlyMediaIngestLimit,
      periodYm,
      recallsResetAt: nextUtcMonthIso(),
    },
    currentPeriodEnd: account?.currentPeriodEnd ?? null,
    cancelAtPeriodEnd: account?.cancelAtPeriodEnd ?? false,
    canManage: !!account?.providerCustomerId,
    plans: Object.values(allPlans),
  });
});

// Start a Pro checkout. The provider's page collects the card and the tax.
app.post("/v1/billing/checkout", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireIdentity(auth);
  if (identity instanceof Response) return identity;
  enforceRateLimit(auth, "billing");
  if (!billing || !billingStore) return context.json({ error: "billing_disabled" }, 404);
  if (auth.impersonating) return context.json({ error: "impersonating", message: "Stop viewing as another account first." }, 400);
  const rawBody = await context.req.text();
  let parsedBody: z.infer<typeof checkoutInputSchema>;
  if (rawBody.trim()) {
    let rawJson: unknown;
    try {
      rawJson = JSON.parse(rawBody);
    } catch {
      return context.json({ error: "invalid_input", message: "Request body must be valid JSON." }, 400);
    }
    parsedBody = checkoutInputSchema.parse(rawJson);
  }
  const account = await billingStore.account(identity.userId);
  if (effectivePlan(account) === "pro" && !isFoundingFreeActive(account)) {
    return context.json({ error: "already_pro", message: "This account already has Pro." }, 409);
  }
  const origin = requestOrigin(context.req.url, context.req.raw.headers);
  try {
    const url = await createCheckout(billing, {
      userId: identity.userId,
      email: identity.email,
      name: null,
      customerId: account?.providerCustomerId ?? null,
      returnUrl: `${origin}/usage?billing=done`,
      interval: parsedBody?.interval ?? "monthly",
      founding: isFoundingMember(account),
    });
    return context.json({ url });
  } catch (error) {
    return billingProviderFailure(context, error);
  }
});

// A link to the provider's portal: change card, invoices, cancel.
app.post("/v1/billing/portal", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireIdentity(auth);
  if (identity instanceof Response) return identity;
  enforceRateLimit(auth, "billing");
  if (!billing || !billingStore) return context.json({ error: "billing_disabled" }, 404);
  const account = await billingStore.account(identity.userId);
  if (!account?.providerCustomerId) {
    return context.json({ error: "no_subscription", message: "This account has no subscription to manage." }, 404);
  }
  const origin = requestOrigin(context.req.url, context.req.raw.headers);
  try {
    return context.json({ url: await createPortalLink(billing, account.providerCustomerId, `${origin}/usage`) });
  } catch (error) {
    return billingProviderFailure(context, error);
  }
});

// The provider's webhook. No bearer auth: the Standard Webhooks signature is
// the credential, checked against the raw body before anything is parsed.
app.post("/v1/billing/webhook", async (context) => {
  if (!billing || !billingStore) return context.json({ error: "billing_disabled" }, 404);
  enforceRateLimit(undefined, "webhook", context.req.raw.headers);
  const rawBody = await context.req.text();
  const headers = context.req.raw.headers;
  let payload: unknown;
  try {
    payload = verifyWebhook(billing.webhookKey, rawBody, {
      id: headers.get("webhook-id"),
      timestamp: headers.get("webhook-timestamp"),
      signature: headers.get("webhook-signature"),
    });
  } catch (error) {
    if (error instanceof WebhookSignatureError || error instanceof SyntaxError) {
      return context.json({ error: "invalid_signature" }, 400);
    }
    throw error;
  }
  const webhookId = headers.get("webhook-id")!;
  const eventType = String((payload as { type?: unknown }).type ?? "unknown");
  if (!await billingStore.claimWebhook(webhookId, eventType)) return context.json({ received: true, duplicate: true });
  try {
    const update = subscriptionUpdateFromEvent(payload, proProductIds(billing));
    const knownUserId = update ? await billingStore.userIdFor(update) : null;
    const previous = knownUserId ? await billingStore.account(knownUserId) : null;
    const userId = update ? await billingStore.applySubscription(update) : null;
    if (update && !userId) console.warn(`[billing] ${eventType} for ${update.providerSubscriptionId} matched no user`);
    if (loops && userStore && update && userId && update.plan === "pro" && update.status === "active") {
      const origin = requestOrigin(context.req.url, context.req.raw.headers);
      const isAnnual = billing.proAnnualProductId !== null && update.productId === billing.proAnnualProductId;
      const isFounding = billing.proFoundingProductId !== null && update.productId === billing.proFoundingProductId;
      const billingCadence = isAnnual ? "yearly" : "monthly";
      const planName = isFounding ? "Founding Pro" : "Pro";
      void (async () => {
        const [user, allPlans] = await Promise.all([
          userStore.userById(userId),
          billingStore.plans(),
        ]);
        if (!user) return;
        const priceUsd = isFounding
          ? FOUNDING_PRICE_USD_MONTHLY
          : isAnnual
            ? allPlans.pro.priceUsdYearly
            : allPlans.pro.priceUsdMonthly;
        await notifyPlanUpgraded({
          user,
          subscriptionId: update.providerSubscriptionId,
          planName,
          billingCadence,
          priceUsd,
          nextBillingDate: update.currentPeriodEnd,
        }, { config: loops, ledger: userStore, appUrl: origin });
      })().catch((error) => {
        console.error("[loops] plan_upgraded error:", error instanceof Error ? error.message : error);
      });
    }
    if (userId && userStore) {
      const [next, user] = await Promise.all([billingStore.account(userId), userStore.userById(userId)]);
      if (next && user) void lifecycle.billingChanged(user, previous, next, lifecycleProducts);
    }
    return context.json({ received: true });
  } catch (error) {
    // Let the provider's retry handle it once whatever failed recovers.
    await billingStore.releaseWebhook(webhookId);
    throw error;
  }
});

// ---- personal-space quota cleanup (src/cleanup.ts) --------------------------

// Discover safe cleanup candidates (superseded, duplicate, unused notes + largest
// imported sources) strictly in the caller's personal space. Never blocked by PlanLimitError.
app.get("/v1/cleanup/candidates", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:read"]);
  if (auth instanceof Response) return auth;
  const personal = personalCleanupContext(operationContextFromAuth(auth));
  return context.json(await discoverCleanupCandidates(store, personal));
});

// Soft-retire selected notes in the caller's personal space via forget() and
// immediately invalidate cached quota counters so writes resume right away.
app.post("/v1/cleanup/retire-notes", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:link"]);
  if (auth instanceof Response) return auth;
  enforceRateLimit(auth, "write");
  const input = await parseJsonOrThrow(context.req.json(), retireNotesInputSchema);
  const op = operationContextFromAuth(auth);
  const personal = personalCleanupContext(op);
  const { retired, skipped, retiredIds } = await retireCleanupNotes(store, input.nodeIds, personal);
  if (retired > 0) {
    if (billingStore && auth.identity && !auth.impersonating) {
      billingStore.invalidateUsage(auth.ownerId ?? auth.identity.userId);
    }
    publishLiveEvent(liveOwnerForOperation(op), {
      type: "forget",
      actorId: auth.actorId,
      nodeIds: retiredIds,
      count: retired,
      title: input.reason ?? null,
    });
  }
  return context.json({ retired, skipped });
});

// Permanently delete selected imported sources in the caller's personal space
// and immediately invalidate cached quota counters.
app.post("/v1/cleanup/delete-sources", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, ["graph:write:ingest"]);
  if (auth instanceof Response) return auth;
  enforceRateLimit(auth, "write");
  const input = await parseJsonOrThrow(context.req.json(), deleteSourcesInputSchema);
  const personal = personalCleanupContext(operationContextFromAuth(auth));
  const result = await deleteCleanupSources(store, input.sourceIds, personal);
  if (result.deleted > 0 && billingStore && auth.identity && !auth.impersonating) {
    billingStore.invalidateUsage(auth.ownerId ?? auth.identity.userId);
  }
  return context.json(result);
});

app.get("/v1/admin/users", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireAdmin(auth);
  if (identity instanceof Response) return identity;
  return context.json({ users: await userStore!.listUsers() });
});

app.post("/v1/admin/users/approve", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireAdmin(auth);
  if (identity instanceof Response) return identity;
  const input = await parseJsonOrThrow(context.req.json(), approveUserInputSchema);
  const transition = await userStore!.setUserStatusWithPrevious(input.clerkUserId, "active", identity.userId);
  if (!transition) return context.json({ error: "not_found", message: "No such user." }, 404);
  if (loops && transition.previousStatus === "waitlisted") {
    const origin = requestOrigin(context.req.url, context.req.raw.headers);
    void notifyWaitlistApproved(transition.user, {
      config: loops,
      ledger: userStore!,
      appUrl: origin,
    }).catch((error) => {
      console.error("[loops] waitlist_approved error:", error instanceof Error ? error.message : error);
    });
  }
  return context.json({ user: transition.user });
});

// Grant / revoke access: move a user between waitlisted / active / suspended.
app.post("/v1/admin/users/status", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireAdmin(auth);
  if (identity instanceof Response) return identity;
  const input = await parseJsonOrThrow(context.req.json(), setUserStatusInputSchema);
  if (input.clerkUserId === identity.clerkUserId) {
    return context.json({ error: "cannot_change_self", message: "You can't change your own access." }, 400);
  }
  const transition = await userStore!.setUserStatusWithPrevious(input.clerkUserId, input.status, identity.userId);
  if (!transition) return context.json({ error: "not_found", message: "No such user." }, 404);
  if (loops && transition.previousStatus === "waitlisted" && transition.user.status === "active") {
    const origin = requestOrigin(context.req.url, context.req.raw.headers);
    void notifyWaitlistApproved(transition.user, {
      config: loops,
      ledger: userStore!,
      appUrl: origin,
    }).catch((error) => {
      console.error("[loops] waitlist_approved error:", error instanceof Error ? error.message : error);
    });
  }
  return context.json({ user: transition.user });
});

// ---- Waitlist -----------------------------------------------------------------

// The landing page's waitlist form. Public: records the email in Loops (which
// sends the "you're on the list" email) and pings the operator in Slack with a
// link to invite them. 404 when Loops is not configured, so the form falls back
// to posting to Loops directly.
app.post("/v1/waitlist", async (context) => {
  if (!lifecycle.emailsEnabled) return context.json({ error: "waitlist_disabled" }, 404);
  enforceRateLimit(undefined, "waitlist", context.req.raw.headers);
  const input = await parseJsonOrThrow(context.req.json(), waitlistInputSchema);
  await lifecycle.waitlistJoined(input.email);
  return context.json({ joined: true });
});

// Let a waitlisted email in. An existing account is approved on the spot (the
// welcome sequence starts from that). An email with no account gets a Clerk
// invitation that marks it pre-approved, and the "you're in" email with its link.
app.post("/v1/admin/waitlist/invite", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireAdmin(auth);
  if (identity instanceof Response) return identity;
  const input = await parseJsonOrThrow(context.req.json(), waitlistInputSchema);
  const existing = await userStore!.userByEmail(input.email);
  if (existing) {
    if (existing.status === "active") return context.json({ result: "already_active", user: existing });
    const approved = await userStore!.setUserStatus(existing.clerkUserId, "active", identity.userId);
    return context.json({ result: "approved", user: approved });
  }
  if (!clerkBackend) return context.json({ error: "clerk_disabled", message: "Clerk is not configured." }, 503);
  const origin = requestOrigin(context.req.url, context.req.raw.headers);
  try {
    const invitation = await clerkBackend.invitations.createInvitation({
      emailAddress: input.email,
      publicMetadata: { [PRE_APPROVED_METADATA_KEY]: true },
      redirectUrl: `${origin}/`,
      // Loops sends the invite in Trove's voice; without Loops, Clerk sends its own.
      notify: !lifecycle.emailsEnabled,
      ignoreExisting: true,
    });
    if (lifecycle.emailsEnabled && invitation.url) await lifecycle.waitlistInvited(input.email, invitation.url);
    return context.json({ result: "invited", email: input.email });
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    return context.json({ error: "invite_failed", message: message.slice(0, 300) }, 502);
  }
});

// Live-configurable plan limits & per-user overrides (no redeploy needed).
app.get("/v1/admin/billing/plans", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireAdmin(auth);
  if (identity instanceof Response) return identity;
  if (!billingStore) {
    return context.json({
      enabled: false,
      plans: [],
      foundingEndsAt: FOUNDING_ENDS_AT,
      foundingPriceUsdMonthly: FOUNDING_PRICE_USD_MONTHLY,
    });
  }
  const plans = await billingStore.plans({ fresh: true });
  return context.json({
    enabled: true,
    plans: Object.values(plans),
    foundingEndsAt: FOUNDING_ENDS_AT,
    foundingPriceUsdMonthly: FOUNDING_PRICE_USD_MONTHLY,
  });
});

app.put("/v1/admin/billing/plans/:id", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireAdmin(auth);
  if (identity instanceof Response) return identity;
  if (!billingStore) return context.json({ error: "billing_disabled" }, 404);
  const rawId = context.req.param("id");
  if (rawId !== "free" && rawId !== "pro") {
    return context.json({ error: "invalid_plan", message: "Plan id must be free or pro." }, 400);
  }
  const input = await parseJsonOrThrow(context.req.json(), updateBillingPlanInputSchema);
  const plan = await billingStore.updatePlan(rawId as PlanId, input);
  return context.json({ plan });
});

app.put("/v1/admin/billing/users/:userId/overrides", async (context) => {
  const auth = await authorizeRequest(context.req.raw.headers, []);
  if (auth instanceof Response) return auth;
  const identity = requireAdmin(auth);
  if (identity instanceof Response) return identity;
  if (!billingStore) return context.json({ error: "billing_disabled" }, 404);
  const input = await parseJsonOrThrow(context.req.json(), setLimitOverridesInputSchema);
  const account = await billingStore.setLimitOverrides(context.req.param("userId"), input);
  return context.json({ account });
});

// First-party PostHog reverse proxy (events, logs, error tracking, and SDK assets).
// Neutral path avoids tracker blockers dropping custom events, logs, and exceptions.
// Mounted only when a PostHog token is configured so self-hosted instances never
// expose an unauthenticated open proxy.
const posthogProxyToken =
  (deps.posthogToken !== undefined
    ? deps.posthogToken
    : (process.env.POSTHOG_PROJECT_TOKEN?.trim() || process.env.VITE_POSTHOG_PROJECT_TOKEN?.trim())) || null;
if (posthogProxyToken) {
  app.use("/pulse/*", defaultApiBodyLimit);
  app.all("/pulse/*", createPostHogProxyHandler());
}

// The companion skills, readable by URL so a user can hand an agent
// "read https://mytrove.in/skills/trove-curate.md and follow it" instead of
// pasting. Same files as the npx install and the MCP prompts (src/skills.ts).
// Public on purpose: they contain procedure, never data.
app.get("/skills.md", (context) =>
  context.body(skillsIndexMarkdown(publicBaseUrl(context)), 200, { "content-type": MARKDOWN, "cache-control": SKILLS_CACHE }),
);
app.get("/llms.txt", (context) =>
  context.body(llmsTxt(publicBaseUrl(context)), 200, { "content-type": "text/plain; charset=utf-8", "cache-control": SKILLS_CACHE }),
);
app.get("/skills/:name", (context) => {
  const skill = getSkill(context.req.param("name").replace(/\.md$/, ""));
  if (!skill) return context.text("Unknown skill.", 404);
  return context.body(skill.raw, 200, { "content-type": MARKDOWN, "cache-control": SKILLS_CACHE });
});

// Serve the built dashboard (web/dist) for any non-API path. Run `npm run build`
// inside web/ first; without a build these routes simply 404.
// Only what falls through to the dashboard reaches this: every route above has already answered.
app.use("/*", async (context, next) => {
  await next();
  const cacheControl = dashboardCacheControl(context.req.path, context.res.headers.get("content-type"));
  if (cacheControl) context.res.headers.set("cache-control", cacheControl);
});
app.use("/*", serveStatic({ root: "./web/dist" }));
// The dashboard's tabs live in the URL, and nothing named /graph exists on
// disk, so the static middleware falls through and each tab path has to be
// handed index.html for a reload or a shared link to reach the app. Named one
// by one and registered last, after every API route, /mcp and the skills
// feeds, so this can only ever answer for a path nothing else claimed.
for (const path of DASHBOARD_PATHS) {
  app.get(path, serveStatic({ path: "./web/dist/index.html" }));
}

  return app;
}

export const createServerApp = createApp;

export type StartServerOptions = {
  /** Start the in-process background job worker (default true). */
  autorunJobs?: boolean;
};

export function resolveEnvFilePath(
  moduleUrl: string = import.meta.url,
  cwd: string = process.cwd(),
): string | null {
  const candidates = [
    fileURLToPath(new URL("../.env", moduleUrl)),
    fileURLToPath(new URL("../../.env", moduleUrl)),
    resolve(cwd, ".env"),
  ];
  for (const candidate of candidates) {
    if (existsSync(candidate)) return candidate;
  }
  return null;
}

export function loadOptionalEnvFile(
  options: { moduleUrl?: string; cwd?: string } = {},
): string | null {
  const envPath = resolveEnvFilePath(options.moduleUrl, options.cwd);
  if (!envPath) return null;
  try {
    process.loadEnvFile(envPath);
    return envPath;
  } catch {
    // .env is optional; real environment variables always win.
    return null;
  }
}

export async function startServer(options: StartServerOptions = {}): Promise<void> {
  loadOptionalEnvFile();

  // Refuse to boot silently with auth disabled when NODE_ENV=production.
  assertStrictProductionConfig(process.env);

  const { store, driver } = createGraphStore();
  const chatModel = createGraphChatModelFromEnv();
  const sharedPool = store instanceof PgGraphStore ? store.getPool() : undefined;

  // User accounts and per-user API keys need Postgres; without it (in-memory
  // dev store) the Clerk/key resolvers stay off and env tokens rule alone.
  const userStore = process.env.DATABASE_URL
    ? new UserStore({ connectionString: process.env.DATABASE_URL, ...(sharedPool ? { pool: sharedPool } : {}) })
    : null;
  // Paid plans (src/billing.ts): on only when a payment provider is configured
  // and accounts exist. Self-hosted, both are null and nothing is metered.
  const billing = userStore ? billingConfigFromEnv() : null;
  const billingStore = billing && process.env.DATABASE_URL
    ? new BillingStore({ connectionString: process.env.DATABASE_URL, ...(sharedPool ? { pool: sharedPool } : {}) })
    : null;
  // Cloudflare R2 / S3 multimodal blob storage (src/blobStore.ts). Optional:
  // unset disables binary uploads cleanly with 501 storage_not_configured.
  const blobConfig = blobConfigFromEnv();
  // Loops communications (src/loops.ts): off when LOOPS_API_KEY is unset or no
  // user directory exists; best-effort and never blocks API responses.
  const loops = userStore ? loopsConfigFromEnv() : null;
  // Lifecycle emails and operator pings (src/lifecycle.ts). Off unless
  // LOOPS_API_KEY / TROVE_SLACK_WEBHOOK_URL are set.
  const lifecycle = new Lifecycle(lifecycleConfigFromEnv(loops));
  const lifecycleProducts = {
    annualProductId: billing?.proAnnualProductId ?? null,
    foundingProductId: billing?.proFoundingProductId ?? null,
  };
  userStore?.onLifecycle({
    userCreated: (user) => void lifecycle.userCreated(user),
  });

  const authResolvers: AuthResolvers = {};
  if (userStore) {
    const sharedResolveSpaces = createSpacesResolver(userStore);
    authResolvers.resolveApiKey = createApiKeyResolver(userStore, sharedResolveSpaces);
    const clerkResolver = createClerkResolver(userStore);
    if (clerkResolver) authResolvers.resolveClerkToken = clerkResolver;
    const oauthResolver = createOAuthResolver(userStore, sharedResolveSpaces);
    if (oauthResolver) authResolvers.resolveOAuthToken = oauthResolver;
    authResolvers.resolveServiceOwnerId = createServiceOwnerResolver(userStore);
  }

  const taskStore = process.env.DATABASE_URL
    ? new McpTaskStore({ connectionString: process.env.DATABASE_URL, ...(sharedPool ? { pool: sharedPool } : {}) })
    : null;
  const mcpSkills = await loadMcpSkillCatalog();
  const clerkBackend = process.env.CLERK_SECRET_KEY
    ? createClerkClient({ secretKey: process.env.CLERK_SECRET_KEY })
    : null;

  const orgStore: OrgStore = sharedPool
    ? new PgOrgStore({ pool: sharedPool })
    : process.env.DATABASE_URL
      ? new PgOrgStore({ connectionString: process.env.DATABASE_URL })
      : new InMemoryOrgStore({ store });
  const policyStore: WorkspacePolicyStore = sharedPool
    ? new PgPolicyStore(sharedPool)
    : new InMemoryPolicyStore();
  const receiptStore: RecallReceiptStore = sharedPool
    ? new PgReceiptStore(sharedPool)
    : new InMemoryReceiptStore();
  const graduatedSkillStore: GraduatedSkillStore = sharedPool
    ? new PgGraduatedSkillStore(sharedPool)
    : new InMemoryGraduatedSkillStore();

  const policyFile = process.env.TROVE_POLICY_FILE?.trim();
  if (policyFile) {
    const seeded = await seedPolicyFromFile(policyStore, null, policyFile);
    console.log(
      `[policy] seeded workspace policy from ${policyFile} (enforcement: ${seeded.policy.enforcement ?? "nudge"}).`,
    );
  }

  let mcpHandler: ReturnType<typeof createMcpHandler> | null = null;
  const app = createApp({
    store,
    driver,
    authResolvers,
    chatModel,
    userStore,
    orgStore,
    billing,
    billingStore,
    blobConfig,
    loops,
    lifecycle,
    taskStore,
    mcpSkills,
    clerkBackend,
    policyStore,
    receiptStore,
    graduatedSkillStore,
    onMcpHandler: (handler) => {
      mcpHandler = handler;
    },
  });

  const port = Number(process.env.PORT ?? "8787");

  // Before anything serves. The exporter has to be registered ahead of the first
  // traced call or that call opens against a no-op tracer and is lost — and the
  // first request can arrive the instant the socket is listening.
  void startTracing().then(() => {
    if (tracingEnabled()) console.log("Langfuse tracing enabled.");
  });

  serve({ fetch: app.fetch, port }, (info) => {
    console.log(`Trove listening on http://localhost:${info.port} (${driver})`);
  });

  // Postgres LISTEN/NOTIFY bridge: instant job wakeups (<50ms) and cross-replica SSE fanout.
  const pgNotifier = driver === "postgres" && process.env.DATABASE_URL
    ? createPgNotifier(process.env.DATABASE_URL, {
      channels: [PG_CHANNEL_JOB, PG_CHANNEL_EVENT],
      onError: (error) => console.warn("[pg-notify]", error instanceof Error ? error.message : String(error)),
    })
    : null;
  const detachLiveEventBridge = pgNotifier ? attachLiveEventBridge(pgNotifier) : null;
  if (pgNotifier) void pgNotifier.start();

  // Background maintenance: drain graph_job (embeddings, lint, projections) so
  // ingests become semantically searchable without a manual jobs:run. Claiming
  // uses `for update skip locked`, so extra instances stay safe. Opt out with
  // `--no-autorun-jobs` (or `{ autorunJobs: false }`).
  const autorunJobs = options.autorunJobs ?? true;
  const worker = autorunJobs
    ? (() => {
      // How often the in-process worker looks for pending jobs. A constant: no
      // deployment has ever wanted a different number, and one that did would
      // rather change it in a diff than in a dashboard.
      const intervalMs = 30_000;
      const weeklyDigestTick = sharedPool && loops
        ? createWeeklyDigestTicker(sharedPool, {
          config: loops,
          log: (message) => console.log(`[job-worker] ${message}`),
        })
        : undefined;
      const started = startJobWorker(store, {
        intervalMs,
        log: (message) => console.log(`[job-worker] ${message}`),
        ...(pgNotifier ? { notifier: pgNotifier } : {}),
        ...(weeklyDigestTick ? { onTick: weeklyDigestTick } : {}),
      });
      console.log(`Job worker running (every ${Math.round(intervalMs / 1000)}s; --no-autorun-jobs disables).`);
      return started;
    })()
    : null;

  // Daily lifecycle pass (src/lifecycleDaily.ts): contact sync plus quiet,
  // renewal and founding reminders. Only with Loops configured and Postgres.
  const stopLifecycleDaily = lifecycle.emailsEnabled && sharedPool
    ? startLifecycleDaily(() => runLifecycleDailyPass({
      pool: sharedPool,
      lifecycle,
      billingStore,
      products: lifecycleProducts,
    }))
    : null;

  // A signal exits before any timer can fire, so shutdown has to drain the store
  // itself: activation bumps sit in a one-second buffer (src/activation.ts) and
  // would otherwise be lost with the process. Registered whether or not the job
  // worker runs — the buffer fills from reads, not from jobs.
  for (const signal of ["SIGTERM", "SIGINT"] as const) {
    process.once(signal, () => {
      void (async () => {
        // In-flight task executors are fire-and-forget on the request path.
        // On a deliberate exit, drain them briefly so their rows complete
        // instead of sitting "working" until the ten-minute stale check fails
        // them; anything that did not finish inside the grace period is
        // failed here, honestly and immediately.
        for (const taskId of await drainExportTasks(20_000)) {
          await taskStore?.fail(taskId, {
            code: -32603,
            message: "Task lost: the server restarted mid-execution.",
          });
        }
        await worker?.stop();
        detachLiveEventBridge?.();
        await pgNotifier?.close();
        stopLifecycleDaily?.();
        // Tears down the modern MCP leg: aborts in-flight exchanges and closes
        // their per-request instances. Polling tasks survive in Postgres.
        await mcpHandler?.close();
        await taskStore?.close();
        await billingStore?.close();
        await userStore?.close();
        await orgStore.close?.();
        if ("close" in store && typeof store.close === "function") await store.close();
        // Spans are batched, so whatever is still buffered dies with the process
        // unless the exporter is drained here — and the last minute before a
        // deploy is exactly the window you most want to see.
        await flushTracing();
      })().catch(() => undefined).finally(() => process.exit(0));
    });
  }
}

function isDirectExecution(): boolean {
  const entry = process.argv[1];
  if (!entry) return false;
  try {
    return realpathSync(resolve(entry)) === realpathSync(fileURLToPath(import.meta.url));
  } catch {
    return resolve(entry) === fileURLToPath(import.meta.url);
  }
}

if (isDirectExecution()) {
  const autorunJobs = !process.argv.includes("--no-autorun-jobs");
  void startServer({ autorunJobs }).catch((error) => {
    console.error(error instanceof Error ? error.message : error);
    process.exit(1);
  });
}
