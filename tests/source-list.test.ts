/**
 * POST /v1/sources/list: every source a graph holds, once each, a page at a
 * time, for a graph's pinned read-only key, which owns none of them. Runs
 * against the configured store (memory, or Postgres with DATABASE_URL),
 * through the HTTP routes a client uses.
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
type Page = { sources: Listed[]; total: number; nextOffset: number | null };

describe("listing a graph's sources", () => {
  const { store, driver, stamp } = suiteStore("source-list");
  const app = createApp({ store, driver, blobConfig: null });
  const org = `mc-${stamp}`;
  const keys: Record<string, string> = {};

  async function call(
    method: string,
    path: string,
    body: unknown,
    auth: { space: string } | { key: string },
  ): Promise<{ status: number; json: Json }> {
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

  const list = async (key: string, body: Json = {}): Promise<Page> => {
    const { status, json } = await call("POST", "/v1/sources/list", body, { key });
    assert.equal(status, 200, JSON.stringify(json));
    return json as unknown as Page;
  };

  before(async () => {
    await call("PUT", `/v1/admin/orgs/${org}`, { name: "Mission Control" }, { space: "" });
    for (const graph of ["vendor-a", "vendor-b"]) {
      const created = await call("PUT", `/v1/admin/orgs/${org}/graphs/${graph}`, {}, { space: "" });
      assert.ok([200, 201].includes(created.status), JSON.stringify(created.json));
      const minted = await call("POST", `/v1/admin/orgs/${org}/graphs/${graph}/keys`, { name: "reader", scopes: ["graph:read"] }, { space: "" });
      assert.equal(minted.status, 201, JSON.stringify(minted.json));
      keys[graph] = String(minted.json.key);
    }
    const write = (graph: string, id: string, title: string, contentText: string, campaigns: unknown) =>
      call("PUT", `/v1/sources/${id}`, { kind: "file", title, contentText, metadata: { campaigns } }, { space: `${org}/${graph}` });
    assert.equal((await write("vendor-a", "asset:deck", "ICP deck", "We sell to HVAC contractors.", "all")).status, 201);
    assert.equal((await write("vendor-a", "asset:pricing", "Pricing", "Starter costs 99 dollars.", ["c-9"])).status, 201);
    assert.equal((await write("vendor-a", "asset:calls", "Call notes", "Owners ask about missed calls.", ["c-10"])).status, 201);
    assert.equal((await write("vendor-b", "asset:deck", "Other vendor deck", "We sell to dentists.", "all")).status, 201);
  });

  after(async () => {
    await closeStore(store);
  });

  it("gives a read-only key every source of its graph once, page by page", async () => {
    const first = await list(keys["vendor-a"]!, { limit: 2 });
    assert.equal(first.total, 3);
    assert.equal(first.sources.length, 2);
    assert.equal(first.nextOffset, 2);
    const second = await list(keys["vendor-a"]!, { limit: 2, offset: 2 });
    assert.equal(second.nextOffset, null);

    const all = [...first.sources, ...second.sources];
    assert.deepEqual(all.map((source) => source.title).sort(), ["Call notes", "ICP deck", "Pricing"]);
    assert.deepEqual(all.map((source) => source.externalId).sort(), ["asset:calls", "asset:deck", "asset:pricing"]);
    for (const source of all) {
      assert.ok(source.textUnitCount >= 1, `${source.title} holds its text units`);
      assert.equal("contentText" in source, false, "the list leaves the text out");
    }
  });

  it("takes the same metadata filter as search and grep", async () => {
    const page = await list(keys["vendor-a"]!, { metadata: { campaigns: { anyOf: ["all", "c-9"] } } });
    assert.deepEqual(page.sources.map((source) => source.title).sort(), ["ICP deck", "Pricing"]);
    assert.equal(page.total, 2);
  });

  it("never lists another graph's sources", async () => {
    const page = await list(keys["vendor-b"]!);
    assert.deepEqual(page.sources.map((source) => source.title), ["Other vendor deck"]);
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
