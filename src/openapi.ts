/**
 * The published contract for Trove's source and read routes (GET /v1/openapi.json).
 *
 * Request bodies come from the same zod schemas the routes parse, so the spec
 * can't drift from what the server accepts. `info.version` is the API contract
 * version: a breaking change to a route listed here bumps the major and lands
 * under a new path prefix, never in place.
 */
import { z } from "zod";
import {
  grepInputSchema,
  ingestInputSchema,
  readSourceInputSchema,
  listSourcesInputSchema,
  recallInputSchema,
  searchInputSchema,
  upsertSourceInputSchema,
} from "./contracts.js";

export const API_CONTRACT_VERSION = "1.0.0";

/** Every `error` code these routes can answer with, and what each means. */
export const ERROR_CODES: Record<string, string> = {
  invalid_input: "The body, query or a form field failed validation; `issues` lists what.",
  invalid_external_id: "The external id in the path has characters outside letters, digits and . _ : @ -.",
  missing_token: "No Authorization bearer token.",
  invalid_token: "The bearer token is unknown, revoked or expired.",
  insufficient_scope: "The token lacks the scope this route needs.",
  space_not_found: "X-Trove-Space names a graph that doesn't exist.",
  space_forbidden: "The caller may not use that graph (a pinned key aimed at another graph, or a non-admin).",
  space_suspended: "The graph or its org is suspended.",
  space_required: "A team is active, so the write must name `space`; or an admin token listing sources named no graph with X-Trove-Space.",
  invalid_header_combination: "X-Trove-Impersonate can't be combined with X-Trove-Space or X-Trove-Org.",
  secret_in_write: "The text looks like it contains a credential; nothing was saved.",
  credential_in_team_write: "The team-space text looks like it contains a credential; nothing was saved.",
  idempotency_conflict: "This Idempotency-Key was already used for a different request.",
  payload_too_large: "The body or file is over the size limit.",
  unsupported_media_type: "The uploaded file's type isn't supported.",
  corrupt_file: "The uploaded document couldn't be opened.",
  zip_limit_exceeded: "The uploaded document expands past the safety limits.",
  extraction_failed: "Text couldn't be read from the uploaded document.",
  rate_limited: "Too many requests; wait for Retry-After.",
  plan_limit: "The caller's plan limit for this action is used up.",
  not_found: "Nothing exists at that id.",
};

const errorSchema = {
  type: "object",
  required: ["error", "message"],
  properties: {
    error: { type: "string", enum: Object.keys(ERROR_CODES) },
    message: { type: "string" },
    issues: { type: "array", items: { type: "object" } },
  },
} as const;

const sourceSchema = {
  type: "object",
  required: ["id", "kind", "title", "metadata"],
  properties: {
    id: { type: "string", format: "uuid" },
    kind: { type: "string" },
    title: { type: "string" },
    uri: { type: ["string", "null"] },
    metadata: { type: "object" },
    createdAt: { type: "string", format: "date-time" },
  },
} as const;

const textUnitSchema = {
  type: "object",
  properties: {
    id: { type: "string", format: "uuid" },
    sourceId: { type: "string", format: "uuid" },
    ordinal: { type: "integer" },
    text: { type: "string" },
  },
} as const;

const upsertResultSchema = {
  type: "object",
  required: ["source", "textUnits", "externalId", "outcome"],
  properties: {
    source: { $ref: "#/components/schemas/Source" },
    textUnits: { type: "array", items: { $ref: "#/components/schemas/TextUnit" } },
    externalId: { type: "string" },
    outcome: {
      type: "string",
      enum: ["created", "replaced", "unchanged"],
      description: "created: new. replaced: the old text and its units are gone. unchanged: same text, only title, uri and metadata updated.",
    },
  },
} as const;

function body(schema: z.ZodType): Record<string, unknown> {
  return { required: true, content: { "application/json": { schema: z.toJSONSchema(schema, { io: "input", unrepresentable: "any" }) } } };
}

function ok(description: string, schema: Record<string, unknown> = { type: "object" }): Record<string, unknown> {
  return { description, content: { "application/json": { schema } } };
}

const errors = (...statuses: number[]): Record<string, unknown> =>
  Object.fromEntries(statuses.map((status) => [String(status), { $ref: `#/components/responses/Error` }]));

const externalIdParam = {
  name: "externalId",
  in: "path",
  required: true,
  description: "The caller's own id for the source, unique per graph: 1-200 of letters, digits, . _ : @ -.",
  schema: { type: "string", pattern: "^[A-Za-z0-9._:@-]{1,200}$" },
};

const idempotencyHeader = {
  name: "Idempotency-Key",
  in: "header",
  required: false,
  description: "Up to 128 characters. A repeat with the same request returns the first answer with `Idempotent-Replayed: true`; the same key with a different request is a 409 idempotency_conflict. Only successful answers are kept.",
  schema: { type: "string", maxLength: 128 },
};

const uploadForm = {
  required: true,
  content: {
    "multipart/form-data": {
      schema: {
        type: "object",
        required: ["file"],
        properties: {
          file: { type: "string", format: "binary", description: "Up to 15 MB. PDF, DOCX, PPTX, PPT, XLSX, TXT, MD, CSV, JSON, images and audio." },
          title: { type: "string" },
          uri: { type: "string" },
          caption: { type: "string" },
          contentText: { type: "string", description: "Text to store instead of extracting it from the file." },
          metadata: { type: "string", description: "A JSON object, as a string." },
          space: { type: "string", enum: ["mine", "team"] },
          idempotencyKey: { type: "string", description: "Same as the Idempotency-Key header; the header wins." },
        },
      },
    },
  },
};

const metadataFilterDescription =
  "Optional `metadata` filter on reads: every key must match (JSONB containment). " +
  "`{ key: { anyOf: [a, b] } }` matches a value equal to, or an array holding, any listed item. Any other `$`-operator is a 400.";

export function buildOpenApiDocument(): Record<string, unknown> {
  return {
    openapi: "3.1.0",
    info: {
      title: "Trove API",
      version: API_CONTRACT_VERSION,
      description: "Sources and reads. Graph selection: a space-pinned trove_ key, or a graph:admin token with X-Trove-Space: <org>/<graph>.",
    },
    servers: [{ url: "/" }],
    security: [{ bearer: [] }],
    paths: {
      "/v1/sources/{externalId}": {
        put: {
          summary: "Create or replace a source under the caller's own id",
          description: "Never merges with another source that has the same text. Scope graph:write:ingest.",
          parameters: [externalIdParam, idempotencyHeader],
          requestBody: body(upsertSourceInputSchema),
          responses: {
            "201": ok("Created", { $ref: "#/components/schemas/UpsertResult" }),
            "200": ok("Replaced or unchanged", { $ref: "#/components/schemas/UpsertResult" }),
            ...errors(400, 401, 403, 404, 409, 413, 429),
          },
        },
        delete: {
          summary: "Delete the source under the caller's own id",
          description: "Removes the source, its text units and chunks. Deleting an id that holds nothing returns deleted: false.",
          parameters: [
            externalIdParam,
            idempotencyHeader,
            { name: "space", in: "query", required: false, schema: { type: "string", enum: ["mine", "team"] } },
          ],
          responses: {
            "200": ok("Done", { type: "object", required: ["deleted"], properties: { deleted: { type: "boolean" } } }),
            ...errors(400, 401, 403, 404, 409, 429),
          },
        },
      },
      "/v1/sources/{externalId}/file": {
        put: {
          summary: "Upload a file as the source under the caller's own id",
          description: "Trove extracts the text, then creates or replaces the source as PUT /v1/sources/{externalId} does.",
          parameters: [externalIdParam, idempotencyHeader],
          requestBody: uploadForm,
          responses: {
            "201": ok("Created"),
            "200": ok("Replaced or unchanged"),
            ...errors(400, 401, 403, 404, 409, 413, 422, 429),
          },
        },
      },
      "/v1/sources/upload": {
        post: {
          summary: "Upload a file as a new source",
          parameters: [idempotencyHeader],
          requestBody: uploadForm,
          responses: { "201": ok("Created"), ...errors(400, 401, 403, 404, 409, 413, 422, 429) },
        },
      },
      "/v1/ingest": {
        post: {
          summary: "Add a source from text",
          description: "Identical text from the same owner merges into one source. Use PUT /v1/sources/{externalId} to keep sources apart by your own id.",
          requestBody: body(ingestInputSchema),
          responses: { "201": ok("Created", { type: "object", properties: { source: { $ref: "#/components/schemas/Source" } } }), ...errors(400, 401, 403, 404, 413, 429) },
        },
      },
      "/v1/search": {
        post: {
          summary: "Search nodes and text units",
          description: `${metadataFilterDescription} Scope graph:read.`,
          requestBody: body(searchInputSchema),
          responses: { "200": ok("Matches with a `sources` map"), ...errors(400, 401, 403, 404, 429) },
        },
      },
      "/v1/recall": {
        post: {
          summary: "A token-budgeted brief for a question",
          description: `${metadataFilterDescription} Scope graph:read; 60 a minute per caller.`,
          requestBody: body(recallInputSchema),
          responses: { "200": ok("{ context, atoms, evidence, citations, sources, … }"), ...errors(400, 401, 403, 404, 429) },
        },
      },
      "/v1/grep": {
        post: {
          summary: "Exact or regex match over nodes and sources",
          description: `${metadataFilterDescription} Scope graph:read.`,
          requestBody: body(grepInputSchema),
          responses: { "200": ok("{ matches, truncated }"), ...errors(400, 401, 403, 404, 429) },
        },
      },
      "/v1/sources/list": {
        post: {
          summary: "List every source in the graph, oldest first, a page at a time",
          description: "Each source appears without its text, with the caller's id for it (externalId) and how many text units it holds. Pass the previous page's nextCursor as cursor. A source added or replaced while you page appears at the end; a replaced source gets a new id, so key what you collect on externalId, or on id when externalId is null. Takes the same metadata filter as search and grep. An admin token must name the graph with X-Trove-Space. Read a source's text with POST /v1/source.",
          requestBody: body(listSourcesInputSchema),
          responses: {
            "200": ok("{ sources, nextCursor }", {
              type: "object",
              required: ["sources", "nextCursor"],
              properties: {
                sources: {
                  type: "array",
                  items: {
                    allOf: [
                      { $ref: "#/components/schemas/Source" },
                      {
                        type: "object",
                        properties: {
                          externalId: { type: ["string", "null"] },
                          textUnitCount: { type: "integer" },
                          mimeType: { type: "string" },
                          byteSize: { type: "integer" },
                        },
                      },
                    ],
                  },
                },
                nextCursor: { type: ["string", "null"], description: "Pass back as cursor for the next page; null on the last one." },
              },
            }),
            ...errors(400, 401, 403),
          },
        },
      },
      "/v1/source": {
        post: {
          summary: "Read one source's full text",
          requestBody: body(readSourceInputSchema),
          responses: { "200": ok("{ source }", { type: "object", properties: { source: { $ref: "#/components/schemas/Source" } } }), ...errors(400, 401, 403, 404) },
        },
      },
    },
    components: {
      securitySchemes: { bearer: { type: "http", scheme: "bearer" } },
      schemas: { Error: errorSchema, Source: sourceSchema, TextUnit: textUnitSchema, UpsertResult: upsertResultSchema },
      responses: {
        Error: {
          description: Object.entries(ERROR_CODES).map(([code, meaning]) => `- \`${code}\`: ${meaning}`).join("\n"),
          content: { "application/json": { schema: { $ref: "#/components/schemas/Error" } } },
        },
      },
    },
  };
}
