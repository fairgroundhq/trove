/**
 * POST /v1/sources/list: every source a graph holds, a page at a time, for a
 * graph's pinned read-only key, which owns none of them, while Mission Control
 * keeps adding, replacing and deleting sources. Runs against the configured
 * store (memory, or Postgres with DATABASE_URL), through the HTTP routes a
 * client uses.
 */
import { after, before, describe, it } from "node:test";
import assert from "node:assert/strict";
import { createApp } from "../src/server.js";
import { closeStore, isolateDatabase, suiteStore, withEnv } from "./helpers.js";

await isolateDatabase("source-list");

const ADMIN_TOKEN = "adm_source_list_001";
const ENV: Record<string, string | undefined> = {
  TROVE_SERVICE_TOKENS: `${ADMIN_TOKEN}|mc-ingest|graph:admin`,
  CLERK_SECRET_KEY: undefined,
  CLERK_PUBLISHABLE_KEY: undefined,
  VITE_CLERK_PUBLISHABLE_KEY: undefined,
};

type Json = Record<string, unknown>;
type Listed = { id: string; title: string; externalId: string | null; textUnitCount: number; metadata: Json };
type Page = { sources: Listed[]; nextCursor: string | null };
type Auth = { space: string } | { key: string };

describe("listing a graph's sources", () => {
  const { store, driver, stamp } = suiteStore("source-list");
  const app = createApp({ store, driver, blobConfig: null });
  const org = `mc-${stamp}`;
  const keys: Record<string, string> = {};

  async function call(method: string, path: string, body: unknown, auth: Auth): Promise<{ status: number; json: Json }> {
    const headers: Record<string, string> = {
      "content-type": "application/json",
      ...("key" in auth
        ? { authorization: `Bearer ${auth.key}` }
        : { authorization: `Bearer ${ADMIN_TOKEN}`, ...(auth.space ? { "x-trove-space": auth.space } : {}) }),
    };
    const response = await withEnv(ENV, () => app.request(path, { method, headers, body: JSON.stringify(body) }));
    const text = await response.text();
    return { status: response.status, json: text ? (JSON.parse(text) as Json) : {} };
  }

  const list = async (auth: Auth, body: Json = {}): Promise<Page> => {
    const { status, json } = await call("POST", "/v1/sources/list", body, auth);
    assert.equal(status, 200, JSON.stringify(json));
    return json as unknown as Page;
  };

  /** Every page, in order; `between` runs after each page but the last. */
  const listAll = async (auth: Auth, body: Json, between: (page: number) => Promise<void> = async () => {}) => {
    const seen: Listed[] = [];
    let cursor: string | null = null;
    for (let page = 1; ; page += 1) {
      const result = await list(auth, { ...body, ...(cursor ? { cursor } : {}) });
      seen.push(...result.sources);
      cursor = result.nextCursor;
      if (!cursor) return seen;
      await between(page);
    }
  };

  const write = (graph: string, id: string, title: string, contentText: string, campaigns: unknown = "all") =>
    call("PUT", `/v1/sources/${id}`, { kind: "file", title, contentText, metadata: { campaigns } }, { space: `${org}/${graph}` });

  before(async () => {
    await call("PUT", `/v1/admin/orgs/${org}`, { name: "Mission Control" }, { space: "" });
    for (const graph of ["vendor-a", "vendor-b", "vendor-c"]) {
      const created = await call("PUT", `/v1/admin/orgs/${org}/graphs/${graph}`, {}, { space: "" });
      assert.ok([200, 201].includes(created.status), JSON.stringify(created.json));
      const minted = await call("POST", `/v1/admin/orgs/${org}/graphs/${graph}/keys`, { name: "reader", scopes: ["graph:read"] }, { space: "" });
      assert.equal(minted.status, 201, JSON.stringify(minted.json));
      keys[graph] = String(minted.json.key);
    }
    assert.equal((await write("vendor-a", "asset:deck", "ICP deck", "We sell to HVAC contractors.")).status, 201);
    assert.equal((await write("vendor-a", "asset:pricing", "Pricing", "Starter costs 99 dollars.", ["c-9"])).status, 201);
    assert.equal((await write("vendor-a", "asset:calls", "Call notes", "Owners ask about missed calls.", ["c-10"])).status, 201);
    assert.equal((await write("vendor-b", "asset:deck", "Other vendor deck", "We sell to dentists.")).status, 201);
  });

  after(async () => {
    await closeStore(store);
  });

  it("gives a read-only key every source of its graph once, page by page, oldest first", async () => {
    const first = await list({ key: keys["vendor-a"]! }, { limit: 2 });
    assert.deepEqual(first.sources.map((source) => source.title), ["ICP deck", "Pricing"]);
    assert.ok(first.nextCursor);
    const second = await list({ key: keys["vendor-a"]! }, { limit: 2, cursor: first.nextCursor });
    assert.deepEqual(second.sources.map((source) => source.title), ["Call notes"]);
    assert.equal(second.nextCursor, null);

    for (const source of [...first.sources, ...second.sources]) {
      assert.ok(source.externalId?.startsWith("asset:"), `${source.title} carries its externalId`);
      assert.ok(source.textUnitCount >= 1, `${source.title} holds its text units`);
      assert.equal("contentText" in source, false, "the list leaves the text out");
    }
  });

  it("reaches every source Mission Control adds, replaces or deletes while a caller pages", async () => {
    for (const id of ["deck", "t1", "t2", "t3", "t4", "t5"]) {
      assert.equal((await write("vendor-c", id, id, `${id} text`)).status, 201);
    }
    const reader = { key: keys["vendor-c"]! };
    const seen = await listAll(reader, { limit: 2 }, async (page) => {
      if (page !== 1) return;
      // Page 1 held deck and t1. Re-send deck (seen) and t3 (not yet seen), add t6, delete t4 (not yet seen).
      assert.equal((await write("vendor-c", "deck", "deck", "deck text, edited")).status, 200);
      assert.equal((await write("vendor-c", "t3", "t3", "t3 text, edited")).status, 200);
      assert.equal((await write("vendor-c", "t6", "t6", "t6 text")).status, 201);
      assert.equal((await call("DELETE", "/v1/sources/t4", undefined, { space: `${org}/vendor-c` })).status, 200);
    });

    const ids = seen.map((source) => source.id);
    assert.equal(new Set(ids).size, ids.length, `no source listed twice: ${seen.map((s) => s.externalId).join(", ")}`);
    const latest = new Map(seen.map((source) => [source.externalId, source.id]));
    const current = await listAll(reader, { limit: 200 });
    assert.deepEqual([...latest.keys()].sort(), ["deck", "t1", "t2", "t3", "t5", "t6"]);
    for (const source of current) {
      assert.equal(latest.get(source.externalId), source.id, `${source.externalId}: the caller ends on its current id`);
    }
  });

  it("pages through the same metadata filter as search and grep", async () => {
    const seen = await listAll({ key: keys["vendor-a"]! }, { limit: 1, metadata: { campaigns: { anyOf: ["all", "c-9"] } } });
    assert.deepEqual(seen.map((source) => source.title), ["ICP deck", "Pricing"]);
  });

  it("never lists another graph's sources", async () => {
    const page = await list({ key: keys["vendor-b"]! });
    assert.deepEqual(page.sources.map((source) => source.title), ["Other vendor deck"]);
  });

  it("lists the graph an admin token names, and refuses to list every graph", async () => {
    const named = await list({ space: `${org}/vendor-b` });
    assert.deepEqual(named.sources.map((source) => source.title), ["Other vendor deck"]);
    const unnamed = await call("POST", "/v1/sources/list", {}, { space: "" });
    assert.equal(unnamed.status, 400);
    assert.equal(unnamed.json.error, "space_required");
  });

  it("ends with an empty last page past the final source, and refuses a cursor it never handed out", async () => {
    const first = await list({ key: keys["vendor-b"]! }, { limit: 1 });
    assert.equal(first.nextCursor, null);
    const forged = await call("POST", "/v1/sources/list", { cursor: "not-a-cursor" }, { key: keys["vendor-b"]! });
    assert.equal(forged.status, 400);
    assert.equal(forged.json.error, "invalid_input");
  });

  it("needs a key that may read", async () => {
    const { status } = await call("POST", "/v1/sources/list", {}, { key: "trove_not_a_real_key" });
    assert.equal(status, 401);
  });

  it("is published in the versioned spec", async () => {
    const response = await app.request("/v1/openapi.json");
    const spec = (await response.json()) as { paths: Record<string, Record<string, unknown>> };
    assert.ok(spec.paths["/v1/sources/list"]?.post);
  });
});
