import { Elysia } from "elysia";
import { CLUSTER_UI_HTML } from "./cluster.html.js";
import { MAX_BODY, originOf, parseId } from "./id.js";
import type { CreateMsg, ResonateActorRef, ResonateSocketMetadata, SettleMsg } from "./index.js";
import type { FuncStat, OverviewResult, RunsQuery, RunsResult } from "./index-actor.js";
import { toError } from "./sdk.js";
import type { SettledState } from "./store.js";

const META_DO = "__resonate_v1_meta";
const SETTLED_STATES = new Set<string>(["resolved", "rejected", "rejected_canceled", "rejected_timedout"]);

export interface WebSocketGrant {
  websocketUrl: string;
}

export interface ClusterBinding {
  readonly name: string;
  readonly actorName: string;
  get(actorId: string): ResonateActorRef;
  prepareWebsocket?(opts: { actorId: string; metadata: ResonateSocketMetadata }): Promise<WebSocketGrant>;
}

export interface ClusterIndexClient {
  getBinding(id: string): Promise<string | null>;
  overview(): Promise<OverviewResult>;
  runs(query: RunsQuery): Promise<RunsResult>;
  functions(): Promise<FuncStat[]>;
}

export interface ClusterAppOptions {
  bindings: readonly ClusterBinding[];
  index?: ClusterIndexClient;
  actorUrl?: string;
  apiKey?: string;
}

type PublicMsg =
  | ({ kind: "create" } & CreateMsg)
  | ({ kind: "settle" } & SettleMsg);

interface ClientSocket {
  readonly id: string;
  readonly data: { readonly request: Request };
  send(data: string): unknown;
  close(code?: number, reason?: string): unknown;
}

interface BridgeState {
  upstream?: WebSocket;
  closed: boolean;
}

type StubResolution =
  | { readonly ok: true; readonly id: string; readonly binding: string; readonly stub: ResonateActorRef }
  | { readonly ok: false; readonly response: Response };

type BoundedBodyResult =
  | { readonly ok: true; readonly value: unknown }
  | { readonly ok: false; readonly response: Response };

type ParseResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: string };

export function createClusterApp(opts: ClusterAppOptions) {
  const defaultBinding = opts.bindings[0];
  if (!defaultBinding) {
    throw new Error("At least one ClusterBinding is required");
  }

  const bindingList = opts.bindings.map((b) => b.name);
  const byName = new Map(opts.bindings.map((b) => [b.name, b]));
  const index = opts.index;
  const actorUrl = trimTrailingSlashes(opts.actorUrl ?? defaultActorUrl());
  const apiKey = opts.apiKey ?? defaultApiKey();
  const bridges = new Map<string, BridgeState>();

  let catalogCache: Record<string, string[]> | null = null;

  return new Elysia()
    .ws("/p/*", {
      open: handleSocketOpen,
      message: handleSocketMessage,
      close: handleSocketClose,
    })
    .get("/p/*", ({ request }) => handlePromiseGet(request))
    .post("/p/*", ({ request }) => handlePromisePost(request), { parse: "none" })
    .all("/p/*", () => jsonError("method not allowed", 405))
    .get("/api/overview", handleOverview)
    .get("/api/runs", ({ request }) => handleRunsList(request))
    .get("/api/functions", handleFunctions)
    .post("/api/runs/*", ({ request }) => handleRunAction(request), { parse: "none" })
    .get("/api/runs/*", ({ request }) => handleRunDetail(request))
    .get("/", renderUi)
    .get("/*", renderUi);

  async function getCatalog(): Promise<Record<string, string[]>> {
    if (catalogCache !== null) {
      return catalogCache;
    }
    const entries = await Promise.all(opts.bindings.map(describeBinding));
    const catalog = Object.fromEntries(entries.map((entry) => [entry.name, entry.functions]));
    if (entries.every((entry) => entry.ok)) {
      catalogCache = catalog;
    }
    return catalog;
  }

  async function describeBinding(
    binding: ClusterBinding,
  ): Promise<{ name: string; functions: string[]; ok: boolean }> {
    try {
      const info = await binding.get(META_DO).describe();
      return { name: binding.name, functions: extractFunctions(info), ok: true };
    } catch {
      return { name: binding.name, functions: [], ok: false };
    }
  }

  function bindingFromHint(hint?: unknown): ClusterBinding | undefined {
    const raw = stringOrUndefined(hint);
    if (raw === undefined) {
      return undefined;
    }
    return byName.get(stripDoPrefix(raw));
  }

  async function lookupIndexedBinding(id: string): Promise<ClusterBinding | undefined> {
    if (!index) {
      return undefined;
    }
    const stored = await fetchIndexedBindingName(index, originOf(id));
    if (stored === null) {
      return undefined;
    }
    return byName.get(stored);
  }

  async function resolveBinding(id: string, hint?: unknown): Promise<ClusterBinding> {
    const hinted = bindingFromHint(hint);
    if (hinted !== undefined) {
      return hinted;
    }
    const indexed = await lookupIndexedBinding(id);
    if (indexed !== undefined) {
      return indexed;
    }
    return defaultBinding;
  }

  async function resolveStub(rawId: string, hint?: unknown): Promise<StubResolution> {
    const id = parseId(rawId);
    if (id === null) {
      return { ok: false, response: jsonError("invalid promise id", 400) };
    }
    const target = await resolveBinding(id, hint);
    return { ok: true, id, binding: target.name, stub: target.get(originOf(id)) };
  }

  async function requestGrant(target: ClusterBinding, promiseId: string): Promise<WebSocketGrant> {
    const actorId = originOf(promiseId);
    const metadata: ResonateSocketMetadata = { promiseId };
    if (target.prepareWebsocket) {
      return target.prepareWebsocket({ actorId, metadata });
    }
    return fetchWebSocketGrant(actorUrl, apiKey, target.actorName, actorId, metadata);
  }

  function handleSocketOpen(ws: ClientSocket): void {
    const state: BridgeState = { closed: false };
    bridges.set(ws.id, state);
    const reqUrl = new URL(ws.data.request.url);
    const id = parsePromisePath(reqUrl.pathname);
    if (id === null) {
      closeClientWithError(ws, state, "invalid promise id", 1000, "invalid promise id");
    } else {
      const hint = firstHint(reqUrl.searchParams.get("target"), reqUrl.searchParams.get("binding"));
      void connectBridge(ws, state, id, hint);
    }
  }

  async function connectBridge(ws: ClientSocket, state: BridgeState, id: string, hint?: string): Promise<void> {
    try {
      const target = await resolveBinding(id, hint);
      const grant = await requestGrant(target, id);
      attachUpstream(ws, state, grant.websocketUrl);
    } catch (err) {
      closeClientWithError(ws, state, toError(err).message, 1011, "upstream connect failed");
    }
  }

  function attachUpstream(ws: ClientSocket, state: BridgeState, websocketUrl: string): void {
    if (state.closed) {
      return;
    }
    const upstream = new WebSocket(websocketUrl);
    state.upstream = upstream;
    upstream.addEventListener("message", (ev) => forwardUpstreamMessage(ws, state, ev.data));
    upstream.addEventListener("close", (ev) => closeFromUpstream(ws, state, ev.code, ev.reason));
    upstream.addEventListener("error", () => closeFromUpstream(ws, state, 1011, "upstream error"));
  }

  function handleSocketMessage(ws: ClientSocket): void {
    safeSend(ws, JSON.stringify({ error: "read-only wait socket" }));
  }

  function handleSocketClose(ws: ClientSocket): void {
    const state = bridges.get(ws.id);
    bridges.delete(ws.id);
    if (state === undefined) {
      return;
    }
    state.closed = true;
    closeUpstream(state.upstream);
  }

  async function handlePromiseGet(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const id = parseId(url.pathname.slice(3));
    if (id === null) {
      return jsonError("invalid promise id", 400);
    }
    const hint = firstHint(url.searchParams.get("target"), url.searchParams.get("binding"));
    const target = await resolveBinding(id, hint);
    return respondPromiseGet(target.get(originOf(id)), id, url.searchParams.has("trace"));
  }

  async function respondPromiseGet(stub: ResonateActorRef, id: string, includeTrace: boolean): Promise<Response> {
    if (includeTrace) {
      return Response.json(await stub.trace());
    }
    return jsonOrNotFound(await stub.get(id));
  }

  async function handlePromisePost(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const id = parseId(url.pathname.slice(3));
    if (id === null) {
      return jsonError("invalid promise id", 400);
    }
    const body = await readBoundedJson(request);
    if (!body.ok) {
      return body.response;
    }
    return dispatchPublicMessage(url, id, body.value);
  }

  async function dispatchPublicMessage(url: URL, id: string, raw: unknown): Promise<Response> {
    const parsed = parsePublicMsg(raw);
    if (!parsed.ok) {
      return jsonError(parsed.error, 400);
    }
    const hint = extractPublicHint(url, parsed.value);
    const target = await resolveBinding(id, hint);
    return executePublicMessage(target.get(originOf(id)), id, parsed.value);
  }

  async function executePublicMessage(stub: ResonateActorRef, id: string, msg: PublicMsg): Promise<Response> {
    try {
      return await runPublicMessage(stub, id, msg);
    } catch (e) {
      return jsonError(toError(e).message, 400);
    }
  }

  async function runPublicMessage(stub: ResonateActorRef, id: string, msg: PublicMsg): Promise<Response> {
    switch (msg.kind) {
      case "create":
        return Response.json(await stub.create({ ...msg, id }));
      case "settle":
        return jsonOrNotFound(await stub.settle({ ...msg, id }));
    }
  }

  async function handleOverview(): Promise<Response> {
    const catalog = await getCatalog();
    if (!index) {
      return Response.json({
        indexed: false,
        bindings: bindingList,
        catalog,
        counts: null,
        halted: [],
        failed: [],
        pending: [],
      });
    }
    const data = await index.overview();
    return Response.json({
      indexed: true,
      bindings: bindingList,
      catalog,
      counts: data.counts,
      halted: data.halted,
      failed: data.failed,
      pending: data.pending,
    });
  }

  async function handleRunsList(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const catalog = await getCatalog();
    if (!index) {
      return Response.json({
        indexed: false,
        bindings: bindingList,
        catalog,
        runs: [],
        funcs: [],
        total: 0,
      });
    }
    const res = await index.runs(parseRunsQuery(url.searchParams));
    const allFuncs = collectSortedFunctions(catalog, res.funcs);
    return Response.json({
      indexed: true,
      bindings: bindingList,
      catalog,
      total: res.total,
      runs: res.runs,
      funcs: allFuncs,
    });
  }

  async function handleFunctions(): Promise<Response> {
    const catalog = await getCatalog();
    if (!index) {
      return Response.json({
        indexed: false,
        bindings: bindingList,
        catalog,
        functions: mergeFunctions(catalog, []),
      });
    }
    const rows = await index.functions();
    return Response.json({
      indexed: true,
      bindings: bindingList,
      catalog,
      functions: mergeFunctions(catalog, rows),
    });
  }

  async function handleRunAction(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const rest = url.pathname.slice("/api/runs/".length);
    const action = parseRunActionPath(rest);
    if (action === null) {
      return jsonError("not found", 404);
    }
    return dispatchRunAction(action.kind, action.rawId, url, request);
  }

  async function dispatchRunAction(
    kind: RunActionKind,
    rawId: string,
    url: URL,
    request: Request,
  ): Promise<Response> {
    switch (kind) {
      case "create":
        return handleRunCreate(rawId, url, request);
      case "settle":
        return handleRunSettle(rawId, url, request);
      case "halt":
        return handleRunHalt(rawId, url, request);
      case "continue":
        return handleRunContinue(rawId, url, request);
    }
  }

  async function handleRunCreate(rawId: string, url: URL, request: Request): Promise<Response> {
    const body = parseCreateActionBody(await readJsonObject(request));
    const hint = firstHint(
      readTargetTag(body.tags),
      body.target,
      body.binding,
      url.searchParams.get("target"),
      url.searchParams.get("binding"),
    );
    const resolved = await resolveStub(rawId, hint);
    if (!resolved.ok) {
      return resolved.response;
    }
    return invokeCreate(resolved.stub, { ...body.msg, id: resolved.id });
  }

  async function invokeCreate(stub: ResonateActorRef, req: CreateMsg): Promise<Response> {
    try {
      return Response.json(await stub.create(req));
    } catch (e) {
      return jsonError(toError(e).message, 400);
    }
  }

  async function handleRunSettle(rawId: string, url: URL, request: Request): Promise<Response> {
    const parsed = parseSettleActionBody(await readJsonObject(request));
    if (!parsed.ok) {
      return jsonError(parsed.error, 400);
    }
    const hint = firstHint(parsed.value.binding, url.searchParams.get("binding"));
    const resolved = await resolveStub(rawId, hint);
    if (!resolved.ok) {
      return resolved.response;
    }
    return invokeSettle(resolved.stub, { ...parsed.value.msg, id: resolved.id });
  }

  async function invokeSettle(stub: ResonateActorRef, req: SettleMsg): Promise<Response> {
    try {
      return jsonOrNotFound(await stub.settle(req));
    } catch (e) {
      return jsonError(toError(e).message, 400);
    }
  }

  async function handleRunHalt(rawId: string, url: URL, request: Request): Promise<Response> {
    const parsed = parseHaltActionBody(await readJsonObject(request));
    if (!parsed.ok) {
      return jsonError(parsed.error, 400);
    }
    const hint = firstHint(parsed.value.binding, url.searchParams.get("binding"));
    const resolved = await resolveStub(rawId, hint);
    if (!resolved.ok) {
      return resolved.response;
    }
    return jsonOrNotFound(await resolved.stub.halt(parsed.value.reason));
  }

  async function handleRunContinue(rawId: string, url: URL, request: Request): Promise<Response> {
    const body = await readJsonObject(request);
    const hint = firstHint(body.binding, url.searchParams.get("binding"));
    const resolved = await resolveStub(rawId, hint);
    if (!resolved.ok) {
      return resolved.response;
    }
    return jsonOrNotFound(await resolved.stub.continue());
  }

  async function handleRunDetail(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const rawId = url.pathname.slice("/api/runs/".length);
    const resolved = await resolveStub(rawId, url.searchParams.get("binding"));
    if (!resolved.ok) {
      return resolved.response;
    }
    return fetchRunDetail(resolved.binding, resolved.stub, resolved.id);
  }

  async function fetchRunDetail(binding: string, stub: ResonateActorRef, id: string): Promise<Response> {
    const [promise, trace, task] = await Promise.all([stub.get(id), stub.trace(), stub.task()]);
    if (promise === null) {
      return jsonError("not found", 404);
    }
    return Response.json({ binding, promise, trace, task });
  }
}

type RunActionKind = "create" | "settle" | "halt" | "continue";

function renderUi(): Response {
  return new Response(CLUSTER_UI_HTML, { headers: { "content-type": "text/html; charset=utf-8" } });
}

function jsonError(error: string, status: number): Response {
  return Response.json({ error }, { status });
}

function jsonOrNotFound(value: unknown): Response {
  if (value === null) {
    return jsonError("not found", 404);
  }
  return Response.json(value);
}

function trimTrailingSlashes(value: string): string {
  return value.replace(/\/+$/, "");
}

function stripDoPrefix(value: string): string {
  if (value.startsWith("do://")) {
    return value.slice(5);
  }
  return value;
}

function defaultActorUrl(): string {
  if (process.env.TERSE_ACTOR_URL) {
    return trimTrailingSlashes(process.env.TERSE_ACTOR_URL);
  }
  const origin = trimTrailingSlashes(process.env.DURABLE_ACTORS_CONTROL_PLANE_URL ?? "http://127.0.0.1:7100");
  const projectId = process.env.DURABLE_ACTORS_PROJECT_ID ?? "local";
  return `${origin}/v1/projects/${encodeURIComponent(projectId)}/actors`;
}

function defaultApiKey(): string | undefined {
  return firstHint(
    process.env.TERSE_API_KEY,
    process.env.DURABLE_ACTORS_API_KEY,
    process.env.DURABLE_ACTORS_SECRET,
  );
}

async function fetchWebSocketGrant(
  actorUrl: string,
  apiKey: string | undefined,
  actorName: string,
  actorId: string,
  metadata: ResonateSocketMetadata,
): Promise<WebSocketGrant> {
  const headers = buildGrantHeaders(apiKey);
  const url = `${actorUrl}/${encodeURIComponent(actorName)}/${encodeURIComponent(actorId)}/find-websocket`;
  const res = await fetch(url, { method: "POST", headers, body: JSON.stringify({ metadata }) });
  if (!res.ok) {
    throw new Error(`WebSocket grant failed (HTTP ${res.status})`);
  }
  return parseWebSocketGrant(await res.json());
}

function buildGrantHeaders(apiKey: string | undefined): Record<string, string> {
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (apiKey !== undefined) {
    headers.authorization = `Bearer ${apiKey}`;
  }
  return headers;
}

function parseWebSocketGrant(raw: unknown): WebSocketGrant {
  if (!isRecord(raw) || typeof raw.websocketUrl !== "string") {
    throw new Error("Invalid WebSocket grant response");
  }
  return { websocketUrl: raw.websocketUrl };
}

async function fetchIndexedBindingName(index: ClusterIndexClient, originId: string): Promise<string | null> {
  try {
    return await index.getBinding(originId);
  } catch {
    return null;
  }
}

function extractFunctions(info: { functions?: unknown } | undefined): string[] {
  if (info && Array.isArray(info.functions)) {
    return info.functions.filter((item): item is string => typeof item === "string");
  }
  return [];
}

function mergeFunctions(catalog: Record<string, string[]>, rows: FuncStat[]): FuncStat[] {
  const byKey = new Map<string, FuncStat>();
  for (const [binding, fns] of Object.entries(catalog)) {
    seedCatalogFunctions(byKey, binding, fns);
  }
  for (const row of rows) {
    byKey.set(`${row.binding}\0${row.func}`, row);
  }
  return [...byKey.values()].sort(compareFuncStats);
}

function seedCatalogFunctions(byKey: Map<string, FuncStat>, binding: string, fns: string[]): void {
  for (const func of fns) {
    byKey.set(`${binding}\0${func}`, emptyFuncStat(binding, func));
  }
}

function emptyFuncStat(binding: string, func: string): FuncStat {
  return {
    binding,
    func,
    total: 0,
    pending: 0,
    resolved: 0,
    failed: 0,
    avg_ms: null,
    last_run_at: null,
  };
}

function compareFuncStats(a: FuncStat, b: FuncStat): number {
  const byBinding = a.binding.localeCompare(b.binding);
  if (byBinding !== 0) {
    return byBinding;
  }
  return a.func.localeCompare(b.func);
}

function collectSortedFunctions(catalog: Record<string, string[]>, indexedFuncs: string[]): string[] {
  const all = new Set<string>([...Object.values(catalog).flat(), ...indexedFuncs]);
  return [...all].sort();
}

function parsePromisePath(pathname: string): string | null {
  if (!pathname.startsWith("/p/")) {
    return null;
  }
  return parseId(pathname.slice(3));
}

function parseRunActionPath(rest: string): { kind: RunActionKind; rawId: string } | null {
  const suffixes: readonly [string, RunActionKind][] = [
    ["/create", "create"],
    ["/settle", "settle"],
    ["/halt", "halt"],
    ["/continue", "continue"],
  ];
  const match = suffixes.find(([suffix]) => rest.endsWith(suffix));
  if (match === undefined) {
    return null;
  }
  const [suffix, kind] = match;
  return { kind, rawId: rest.slice(0, -suffix.length) };
}

function parseRunsQuery(params: URLSearchParams): RunsQuery {
  return {
    state: nonEmptyString(params.get("state")),
    binding: nonEmptyString(params.get("binding")),
    func: nonEmptyString(params.get("func")),
    q: nonEmptyString(params.get("q")),
    roots: params.get("roots") === "1",
    limit: clampLimit(params.get("limit")),
    offset: clampOffset(params.get("offset")),
  };
}

function clampLimit(raw: string | null): number {
  const value = Number(raw);
  if (Number.isFinite(value) && value > 0) {
    return Math.min(200, Math.max(1, Math.trunc(value)));
  }
  return 50;
}

function clampOffset(raw: string | null): number {
  const value = Number(raw);
  if (Number.isFinite(value)) {
    return Math.min(Number.MAX_SAFE_INTEGER, Math.max(0, Math.trunc(value)));
  }
  return 0;
}

async function readBoundedJson(request: Request): Promise<BoundedBodyResult> {
  const headerLength = request.headers.get("content-length");
  if (headerLength !== null && Number(headerLength) > MAX_BODY) {
    return { ok: false, response: jsonError("body too large", 413) };
  }
  const buffer = await request.arrayBuffer();
  if (buffer.byteLength > MAX_BODY) {
    return { ok: false, response: jsonError("body too large", 413) };
  }
  return decodeJsonBuffer(buffer);
}

function decodeJsonBuffer(buffer: ArrayBuffer): BoundedBodyResult {
  try {
    const value: unknown = JSON.parse(new TextDecoder().decode(buffer));
    return { ok: true, value };
  } catch {
    return { ok: false, response: jsonError("body is not JSON", 400) };
  }
}

async function readJsonObject(request: Request): Promise<Record<string, unknown>> {
  const raw = await request.json().catch(() => null);
  if (isRecord(raw)) {
    return raw;
  }
  return {};
}

function parsePublicMsg(raw: unknown): ParseResult<PublicMsg> {
  if (!isRecord(raw)) {
    return { ok: false, error: "unknown message kind" };
  }
  switch (raw.kind) {
    case "create":
      return { ok: true, value: { kind: "create", ...extractCreateMsg(raw) } };
    case "settle":
      return parsePublicSettleMsg(raw);
    default:
      return { ok: false, error: "unknown message kind" };
  }
}

function parsePublicSettleMsg(raw: Record<string, unknown>): ParseResult<PublicMsg> {
  if (!isSettledState(raw.state)) {
    return { ok: false, error: "Invalid state" };
  }
  return {
    ok: true,
    value: {
      kind: "settle",
      id: stringOrUndefined(raw.id),
      state: raw.state,
      value: raw.value,
    },
  };
}

function extractCreateMsg(raw: Record<string, unknown>): CreateMsg {
  return {
    id: stringOrUndefined(raw.id),
    param: raw.param,
    tags: extractTags(raw.tags),
    timeoutAt: numberOrUndefined(raw.timeoutAt),
  };
}

function extractTags(value: unknown): Record<string, string> | undefined {
  if (isStringRecord(value)) {
    return value;
  }
  return undefined;
}

function parseCreateActionBody(
  raw: Record<string, unknown>,
): { msg: CreateMsg; tags?: Record<string, string>; binding?: string; target?: string } {
  const msg = extractCreateMsg(raw);
  return {
    msg,
    tags: msg.tags,
    binding: stringOrUndefined(raw.binding),
    target: stringOrUndefined(raw.target),
  };
}

function parseSettleActionBody(
  raw: Record<string, unknown>,
): ParseResult<{ msg: SettleMsg; binding?: string }> {
  if (!isSettledState(raw.state)) {
    return { ok: false, error: "Invalid state" };
  }
  return {
    ok: true,
    value: {
      msg: { id: stringOrUndefined(raw.id), state: raw.state, value: raw.value },
      binding: stringOrUndefined(raw.binding),
    },
  };
}

function parseHaltActionBody(
  raw: Record<string, unknown>,
): ParseResult<{ reason?: string; binding?: string }> {
  if (raw.reason !== undefined && typeof raw.reason !== "string") {
    return { ok: false, error: "Invalid reason" };
  }
  return {
    ok: true,
    value: {
      reason: raw.reason,
      binding: stringOrUndefined(raw.binding),
    },
  };
}

function extractPublicHint(url: URL, msg: PublicMsg): string | undefined {
  const queryHint = firstHint(url.searchParams.get("target"), url.searchParams.get("binding"));
  if (queryHint !== undefined) {
    return queryHint;
  }
  if (msg.kind === "create") {
    return readTargetTag(msg.tags);
  }
  return undefined;
}

function readTargetTag(tags: Record<string, string> | undefined): string | undefined {
  if (tags === undefined) {
    return undefined;
  }
  return nonEmptyString(tags["resonate:target"]);
}

function forwardUpstreamMessage(ws: ClientSocket, state: BridgeState, data: unknown): void {
  if (state.closed) {
    return;
  }
  safeSend(ws, stringifySocketData(data));
}

function closeFromUpstream(ws: ClientSocket, state: BridgeState, code: number, reason: string): void {
  if (state.closed) {
    return;
  }
  state.closed = true;
  safeClose(ws, normalizeCloseCode(code), reason);
}

function closeClientWithError(
  ws: ClientSocket,
  state: BridgeState,
  error: string,
  code: number,
  reason: string,
): void {
  if (state.closed) {
    return;
  }
  state.closed = true;
  safeSend(ws, JSON.stringify({ error }));
  safeClose(ws, code, reason);
}

function closeUpstream(upstream: WebSocket | undefined): void {
  if (upstream === undefined) {
    return;
  }
  safeClose(upstream, 1000, "");
}

function safeSend(ws: { send(data: string): unknown }, data: string): void {
  try {
    ws.send(data);
  } catch {}
}

function safeClose(ws: { close(code?: number, reason?: string): unknown }, code: number, reason: string): void {
  try {
    ws.close(code, reason);
  } catch {}
}

function normalizeCloseCode(code: number): number {
  if (code === 1000) {
    return 1000;
  }
  if (code >= 3000 && code <= 4999) {
    return code;
  }
  return 1000;
}

function stringifySocketData(data: unknown): string {
  if (typeof data === "string") {
    return data;
  }
  return String(data);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isStringRecord(value: unknown): value is Record<string, string> {
  if (!isRecord(value)) {
    return false;
  }
  return Object.values(value).every((entry) => typeof entry === "string");
}

function isSettledState(value: unknown): value is SettledState {
  return typeof value === "string" && SETTLED_STATES.has(value);
}

function stringOrUndefined(value: unknown): string | undefined {
  if (typeof value === "string" && value.length > 0) {
    return value;
  }
  return undefined;
}

function nonEmptyString(value: string | null | undefined): string | undefined {
  if (typeof value === "string" && value.length > 0) {
    return value;
  }
  return undefined;
}

function numberOrUndefined(value: unknown): number | undefined {
  if (typeof value === "number") {
    return value;
  }
  return undefined;
}

function firstHint(...candidates: unknown[]): string | undefined {
  const match = candidates.find((candidate): candidate is string => typeof candidate === "string" && candidate.length > 0);
  return match;
}
