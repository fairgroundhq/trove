/**
 * Sources under the caller's own id (PUT / DELETE /v1/sources/:externalId),
 * Idempotency-Key on those writes and on uploads, and the `anyOf` metadata
 * filter. Runs against the configured store (memory, or Postgres with
 * DATABASE_URL), through the HTTP routes a client uses.
 */
import { after, before, describe, it } from "node:test";
import assert from "node:assert/strict";
import { createApp } from "../src/server.js";
import { closeStore, isolateDatabase, suiteStore, withEnv } from "./helpers.js";

await isolateDatabase("source-contract");

const ADMIN_TOKEN = "adm_source_contract_001";
const ENV: Record<string, string | undefined> = {
  TROVE_SERVICE_TOKENS: `${ADMIN_TOKEN}|mc-ingest|graph:admin`,
  CLERK_SECRET_KEY: undefined,
  CLERK_PUBLISHABLE_KEY: undefined,
  VITE_CLERK_PUBLISHABLE_KEY: undefined,
};

type Json = Record<string, unknown>;

describe("sources under the caller's own id", () => {
  const { store, driver, stamp } = suiteStore("source-contract");
  const app = createApp({ store, driver, blobConfig: null });
  const graph = `mc-${stamp}/vendor-a`;
  const otherGraph = `mc-${stamp}/vendor-b`;

  async function call(
    method: string,
    path: string,
    options: { body?: unknown; form?: FormData; headers?: Record<string, string>; space?: string } = {},
  ): Promise<{ status: number; json: Json; headers: Headers }> {
    const headers: Record<string, string> = {
      authorization: `Bearer ${ADMIN_TOKEN}`,
      "x-trove-space": options.space ?? graph,
      ...(options.body !== undefined ? { "content-type": "application/json" } : {}),
      ...options.headers,
    };
    const body = options.form ?? (options.body !== undefined ? JSON.stringify(options.body) : undefined);
    const response = await withEnv(ENV, () => app.request(path, { method, headers, ...(body !== undefined ? { body } : {}) }));
    const text = await response.text();
    return { status: response.status, json: text ? (JSON.parse(text) as Json) : {}, headers: response.headers };
  }

  const grepTitles = async (pattern: string, space?: string): Promise<string[]> => {
    const { json } = await call("POST", "/v1/grep", { body: { pattern, scope: "sources" }, ...(space ? { space } : {}) });
    return (json.matches as Array<{ title: string }>).map((match) => match.title).sort();
  };

  before(async () => {
    const org = `mc-${stamp}`;
    await call("PUT", `/v1/admin/orgs/${org}`, { body: { name: "Mission Control" }, space: "" });
    for (const slug of ["vendor-a", "vendor-b"]) {
      const created = await call("PUT", `/v1/admin/orgs/${org}/graphs/${slug}`, { body: {}, space: "" });
      assert.ok([200, 201].includes(created.status), JSON.stringify(created.json));
    }
  });

  after(async () => {
    await closeStore(store);
  });

  it("replaces a file's text on edit, so only the latest version is found", async () => {
    const first = await call("PUT", "/v1/sources/asset:deck", {
      body: { kind: "file", title: "Deck v1", contentText: "Starter costs 99 dollars", metadata: { campaigns: "all" } },
    });
    assert.equal(first.status, 201);
    assert.equal(first.json.outcome, "created");

    const again = await call("PUT", "/v1/sources/asset:deck", {
      body: { kind: "file", title: "Deck v1 renamed", contentText: "Starter costs 99 dollars", metadata: { campaigns: ["c-9"] } },
    });
    assert.equal(again.status, 200);
    assert.equal(again.json.outcome, "unchanged");
    const unchangedSource = again.json.source as { id: string; title: string; metadata: Json };
    assert.equal(unchangedSource.id, (first.json.source as { id: string }).id);
    assert.deepEqual(unchangedSource.metadata, { campaigns: ["c-9"] });

    const edited = await call("PUT", "/v1/sources/asset:deck", {
      body: { kind: "file", title: "Deck v2", contentText: "Starter now costs 79 dollars", metadata: { campaigns: "all" } },
    });
    assert.equal(edited.status, 200);
    assert.equal(edited.json.outcome, "replaced");

    assert.deepEqual(await grepTitles("Starter"), ["Deck v2"]);
  });

  it("keeps two files with identical text apart, each with its own campaigns", async () => {
    const text = "Identical one-pager text for two campaigns";
    await call("PUT", "/v1/sources/asset:one-pager-9", { body: { kind: "file", title: "One-pager c-9", contentText: text, metadata: { campaigns: ["c-9"] } } });
    await call("PUT", "/v1/sources/asset:one-pager-10", { body: { kind: "file", title: "One-pager c-10", contentText: text, metadata: { campaigns: ["c-10"] } } });

    const { json } = await call("POST", "/v1/grep", { body: { pattern: "Identical one-pager", scope: "sources" } });
    const byTitle = Object.fromEntries(
      (json.matches as Array<{ title: string; metadata: Json }>).map((match) => [match.title, match.metadata.campaigns]),
    );
    assert.deepEqual(byTitle, { "One-pager c-9": ["c-9"], "One-pager c-10": ["c-10"] });
  });

  it("removes a file on delete, and a second delete is not an error", async () => {
    await call("PUT", "/v1/sources/asset:retired", { body: { kind: "file", title: "Old price sheet", contentText: "Retired price sheet 55 dollars" } });
    const removed = await call("DELETE", "/v1/sources/asset:retired");
    assert.equal(removed.status, 200);
    assert.deepEqual(removed.json, { deleted: true });
    assert.deepEqual(await grepTitles("Retired price sheet"), []);

    const again = await call("DELETE", "/v1/sources/asset:retired");
    assert.equal(again.status, 200);
    assert.deepEqual(again.json, { deleted: false });
  });

  it("scopes an id to its graph: the same id in another vendor's graph is a separate source", async () => {
    await call("PUT", "/v1/sources/asset:shared-id", { body: { kind: "file", title: "Vendor A file", contentText: "Vendor A private notes" } });
    await call("PUT", "/v1/sources/asset:shared-id", { body: { kind: "file", title: "Vendor B file", contentText: "Vendor B private notes" }, space: otherGraph });
    await call("DELETE", "/v1/sources/asset:shared-id", { space: otherGraph });

    assert.deepEqual(await grepTitles("private notes"), ["Vendor A file"]);
    assert.deepEqual(await grepTitles("private notes", otherGraph), []);
  });

  it("refuses an id outside the allowed characters", async () => {
    const response = await call("PUT", `/v1/sources/${encodeURIComponent("bad id!")}`, {
      body: { kind: "file", title: "x", contentText: "x" },
    });
    assert.equal(response.status, 400);
    assert.equal(response.json.error, "invalid_external_id");
  });

  it("replays a write repeated under its Idempotency-Key, and refuses the key for a different write", async () => {
    const body = { kind: "file", title: "Retry deck", contentText: "Retry-safe deck text", metadata: {} };
    const headers = { "idempotency-key": "asset:retry:job-1" };
    const first = await call("PUT", "/v1/sources/asset:retry", { body, headers });
    const replay = await call("PUT", "/v1/sources/asset:retry", { body, headers });
    assert.equal(first.status, 201);
    assert.equal(replay.status, 201);
    assert.equal(replay.headers.get("idempotent-replayed"), "true");
    assert.deepEqual(replay.json, first.json);

    const conflict = await call("PUT", "/v1/sources/asset:retry", {
      body: { ...body, contentText: "Different text under the same key" },
      headers,
    });
    assert.equal(conflict.status, 409);
    assert.equal(conflict.json.error, "idempotency_conflict");
  });

  it("replays an upload repeated under its idempotency key instead of storing it twice", async () => {
    const upload = (text: string) => {
      const form = new FormData();
      form.set("file", new Blob([text], { type: "text/plain" }), "notes.txt");
      form.set("idempotencyKey", "upload:notes:job-7");
      return call("POST", "/v1/sources/upload", { form });
    };
    const first = await upload("Upload once: 42 widgets");
    const replay = await upload("Upload once: 42 widgets");
    assert.equal(first.status, 201);
    assert.equal(replay.headers.get("idempotent-replayed"), "true");
    assert.equal((replay.json.source as { id: string }).id, (first.json.source as { id: string }).id);

    const conflict = await upload("A different file under the same key");
    assert.equal(conflict.status, 409);
  });

  it("uploads a file under the caller's id, and replaces it on the next upload", async () => {
    const put = (text: string) => {
      const form = new FormData();
      form.set("file", new Blob([text], { type: "text/plain" }), "sheet.txt");
      form.set("metadata", JSON.stringify({ campaigns: "all" }));
      return call("PUT", "/v1/sources/asset:sheet/file", { form });
    };
    const first = await put("Sheet v1 lists 12 gadgets");
    assert.equal(first.status, 201);
    assert.equal(first.json.externalId, "asset:sheet");
    const second = await put("Sheet v2 lists 15 gadgets");
    assert.equal(second.status, 200);
    assert.equal(second.json.outcome, "replaced");
    assert.deepEqual(await grepTitles("gadgets"), ["sheet.txt"]);
    const { json } = await call("POST", "/v1/grep", { body: { pattern: "gadgets", scope: "sources" } });
    const [match] = json.matches as Array<{ excerpt: string }>;
    assert.match(match?.excerpt ?? "", /15 gadgets/);
  });
});

describe("the anyOf metadata filter", () => {
  const { store, driver, stamp } = suiteStore("source-contract-anyof");
  const app = createApp({ store, driver, blobConfig: null });
  const graph = `mcf-${stamp}/vendor`;

  async function call(method: string, path: string, body?: unknown): Promise<{ status: number; json: Json }> {
    const response = await withEnv(ENV, () =>
      app.request(path, {
        method,
        headers: {
          authorization: `Bearer ${ADMIN_TOKEN}`,
          ...(path.startsWith("/v1/admin") ? {} : { "x-trove-space": graph }),
          "content-type": "application/json",
        },
        ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
      }));
    const text = await response.text();
    return { status: response.status, json: text ? (JSON.parse(text) as Json) : {} };
  }

  before(async () => {
    await call("PUT", `/v1/admin/orgs/mcf-${stamp}`, { name: "Filters" });
    await call("PUT", `/v1/admin/orgs/mcf-${stamp}/graphs/vendor`, {});
    const files: Array<[string, unknown]> = [["every", "all"], ["dental", ["c-9"]], ["vet", ["c-10"]], ["both", ["c-9", "c-10"]]];
    for (const [name, campaigns] of files) {
      await call("PUT", `/v1/sources/asset:${name}`, {
        kind: "file",
        title: `${name} price list`,
        contentText: `Zircon plan price for the ${name} file`,
        metadata: { campaigns },
      });
    }
  });

  after(async () => {
    await closeStore(store);
  });

  const titlesFor = async (route: "/v1/grep" | "/v1/search", metadata: Json): Promise<string[]> => {
    const body = route === "/v1/grep"
      ? { pattern: "Zircon plan", scope: "sources", metadata }
      : { query: "Zircon plan price", mode: "lexical", limit: 20, metadata };
    const { status, json } = await call("POST", route, body);
    assert.equal(status, 200, JSON.stringify(json));
    if (route === "/v1/grep") return (json.matches as Array<{ title: string }>).map((match) => match.title).sort();
    const sources = json.sources as Record<string, { title: string }>;
    return Object.values(sources).map((source) => source.title).sort();
  };

  it("matches a scalar value or an array holding any listed value", async () => {
    for (const route of ["/v1/grep", "/v1/search"] as const) {
      assert.deepEqual(
        await titlesFor(route, { campaigns: { anyOf: ["all", "c-9"] } }),
        ["both price list", "dental price list", "every price list"],
        route,
      );
    }
  });

  it("keeps plain containment filters working as before", async () => {
    assert.deepEqual(await titlesFor("/v1/grep", { campaigns: ["c-10"] }), ["both price list", "vet price list"]);
  });

  it("publishes the filter and the new routes in the versioned spec", async () => {
    const response = await app.request("/v1/openapi.json");
    assert.equal(response.status, 200);
    const spec = (await response.json()) as { info: { version: string }; paths: Record<string, Record<string, unknown>> };
    assert.match(spec.info.version, /^1\./);
    assert.ok(spec.paths["/v1/sources/{externalId}"]?.put);
    assert.ok(spec.paths["/v1/sources/{externalId}"]?.delete);
    assert.ok(spec.paths["/v1/sources/{externalId}/file"]?.put);
  });

  it("refuses an operator it doesn't know instead of matching nothing", async () => {
    const { status, json } = await call("POST", "/v1/grep", { pattern: "Zircon", metadata: { campaigns: { $in: ["c-9"] } } });
    assert.equal(status, 400);
    assert.equal(json.error, "invalid_input");
  });
});
