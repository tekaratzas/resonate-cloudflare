import type { ActorAlarm, ActorDatabase, ActorSocket } from "terse-sdk/actor";
import { drizzle } from "terse-sdk/drizzle";
import { isValidId, originOf } from "./id.js";
import { ResonateIndex, type FuncStat, type IndexRow, type OverviewCounts, type OverviewResult, type RunsQuery, type RunsResult } from "./index-actor.js";
import { storeSchema } from "./schema.js";
import { DEFAULT_TIMEOUT, executeUntilBlocked, toError, type ExecuteOutcome, type Workflow } from "./sdk.js";
import { Store, type OutboxEntry, type PromiseRecord, type SettledState, type Span, type TaskRecord, type TaskState } from "./store.js";

export {
  ResonateIndex,
  type FuncStat,
  type IndexRow,
  type OverviewCounts,
  type OverviewResult,
  type RunsQuery,
  type RunsResult,
} from "./index-actor.js";
export {
  Context,
  DEFAULT_TIMEOUT,
  Future,
  Options,
  constant,
  exponential,
  linear,
  never,
  options,
  type Effect,
  type PromiseOptions,
  type RetryPolicy,
  type RpcOptions,
  type RunOptions,
  type SleepOptions,
  type Workflow,
} from "./sdk.js";
export {
  Store,
  type PromiseRecord,
  type PromiseState,
  type SettledState,
  type Span,
  type SpanKind,
  type TaskRecord,
  type TaskState,
} from "./store.js";

const LEASE_MS = 30_000;
const SETTLED_STATES = new Set<string>(["resolved", "rejected", "rejected_canceled", "rejected_timedout"]);

export interface CreateMsg {
  id?: string;
  param?: { func?: string; args?: unknown[] } | unknown;
  tags?: Record<string, string>;
  timeoutAt?: number;
}

export interface SettleMsg {
  id?: string;
  state: SettledState;
  value?: unknown;
}

export interface RegisterCallbackMsg {
  id?: string;
  address: string;
}

export interface ExecuteMsg {
  promise?: PromiseRecord;
}

export interface ResonateSocketMetadata {
  promiseId: string;
}

export type ResonateSocketOutgoing = { promise: PromiseRecord } | { error: string };

export interface ResonatePeer {
  create?(req: CreateMsg): Promise<PromiseRecord>;
  registerCallback?(req: RegisterCallbackMsg): Promise<PromiseRecord | null>;
  execute(req?: ExecuteMsg): Promise<void>;
}

export interface ResonateActorRef extends ResonatePeer {
  create(req: CreateMsg): Promise<PromiseRecord>;
  get(id?: string): Promise<PromiseRecord | null>;
  settle(req: SettleMsg): Promise<PromiseRecord | null>;
  registerCallback(req: RegisterCallbackMsg): Promise<PromiseRecord | null>;
  execute(req?: ExecuteMsg): Promise<void>;
  trace(): Promise<{ traceId: string; spans: Span[] }>;
  task(): Promise<TaskRecord | null>;
  halt(reason?: string): Promise<TaskRecord | null>;
  continue(): Promise<TaskRecord | null>;
  describe(): Promise<{ functions: string[] }>;
}

export type PeerResolver = (binding: string, name: string) => ResonatePeer | undefined;

export interface IndexClient {
  upsert(row: IndexRow): Promise<void>;
  remove(id: string): Promise<void>;
}

export interface ResonateHost {
  readonly id: string;
  readonly db: ActorDatabase;
  readonly alarm: ActorAlarm;
  getConnections(tag?: string): Promise<readonly ActorSocket<ResonateSocketMetadata, ResonateSocketOutgoing>[]>;
  scheduleTick(): void;
}

export interface ResonateRuntimeOptions<Env = Record<string, unknown>> {
  service: string;
  workflows: Record<string, Workflow<Env>>;
  env?: Env;
  peers: PeerResolver;
  index?: IndexClient;
}

function parseDoAddress(address: string): { binding: string; name: string } | undefined {
  if (!address.startsWith("do://")) return undefined;
  const rest = address.slice(5);
  const slash = rest.indexOf("/");
  if (slash <= 0 || slash === rest.length - 1) return undefined;
  return { binding: rest.slice(0, slash), name: rest.slice(slash + 1) };
}

function validTags(tags: unknown): Record<string, string> | undefined {
  if (tags === undefined) return {};
  if (!tags || typeof tags !== "object" || Array.isArray(tags)) return undefined;
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(tags)) {
    if (typeof v !== "string") return undefined;
    out[k] = v;
  }
  return out;
}

export class ResonateRuntime<Env = Record<string, unknown>> {
  readonly service: string;
  private readonly workflows: Record<string, Workflow<Env>>;
  private readonly env: Env;
  private readonly peers: PeerResolver;
  private readonly index?: IndexClient;
  private readonly store: Store;

  private running = false;
  private pendingRun = false;
  private pendingFlush = false;
  private tickScheduled = false;
  private readonly inFlight = new Set<Promise<void>>();

  constructor(
    private readonly host: ResonateHost,
    opts: ResonateRuntimeOptions<Env>,
  ) {
    this.service = opts.service;
    this.workflows = opts.workflows;
    this.env = (opts.env ?? {}) as Env;
    this.peers = opts.peers;
    this.index = opts.index;
    Store.migrate(host.db);
    this.store = new Store(drizzle(host.db, { schema: storeSchema }), host.id);
  }

  describe(): { functions: string[] } {
    return { functions: Object.keys(this.workflows).sort() };
  }

  async create(req: CreateMsg): Promise<PromiseRecord> {
    const id = req.id ?? this.store.origin;
    if (!isValidId(id) || originOf(id) !== this.store.origin) throw new Error("Invalid promise ID");
    const tags = validTags(req.tags);
    if (!tags) throw new Error("Invalid tags");
    if (id === this.store.origin && !tags["resonate:target"]) {
      tags["resonate:target"] = `do://${this.service}`;
    }
    const now = Date.now();
    const timeoutAt = req.timeoutAt ?? now + DEFAULT_TIMEOUT;
    if (typeof timeoutAt !== "number" || !Number.isFinite(timeoutAt)) throw new Error("Invalid timeoutAt");
    const sweep = await this.store.sweep(now, !this.running);
    const res = await this.store.createPromiseInternal(id, req.param, tags, timeoutAt, now);
    const task = await this.store.getTask();
    const shouldStart = res.created && id === this.store.origin && res.promise.state === "pending" && task !== undefined;
    if (res.created && id === this.store.origin) await this.indexUpsert(res.promise, task);
    await this.afterSweep(sweep, now, shouldStart);
    return res.promise;
  }

  async get(id?: string): Promise<PromiseRecord | null> {
    const target = id ?? this.store.origin;
    const now = Date.now();
    const sweep = await this.store.sweep(now, !this.running);
    const promise = await this.store.getInternal(target);
    await this.afterSweep(sweep, now, false);
    return promise ?? null;
  }

  async settle(req: SettleMsg): Promise<PromiseRecord | null> {
    if (!SETTLED_STATES.has(req.state)) throw new Error("Invalid state");
    const id = req.id ?? this.store.origin;
    const now = Date.now();
    const sweep = await this.store.sweep(now, !this.running);
    const res = await this.store.settlePromiseInternal(id, req.state, req.value, now);
    if (res.transitioned && res.promise) {
      await this.unblockSockets(res.promise);
      if (res.promise.id === this.store.origin) await this.indexUpsert(res.promise);
    }
    await this.afterSweep(sweep, now, res.wake, res.transitioned);
    return res.promise ?? null;
  }

  async registerCallback(req: RegisterCallbackMsg): Promise<PromiseRecord | null> {
    const id = req.id ?? this.store.origin;
    const now = Date.now();
    const sweep = await this.store.sweep(now, !this.running);
    const promise = await this.store.registerCallbackExternal(id, req.address);
    await this.afterSweep(sweep, now, false);
    return promise ?? null;
  }

  async execute(req?: ExecuteMsg): Promise<void> {
    if (req?.promise && req.promise.state !== "pending" && !SETTLED_STATES.has(req.promise.state)) {
      throw new Error("Invalid promise state");
    }
    const now = Date.now();
    const sweep = await this.store.sweep(now, !this.running);
    let wake = req?.promise === undefined;
    if (req?.promise && req.promise.state !== "pending") {
      const settledAt =
        typeof req.promise.settledAt === "number" && Number.isFinite(req.promise.settledAt)
          ? req.promise.settledAt
          : now;
      if (await this.store.settlePromiseExternal(req.promise.id, req.promise.state, req.promise.value, settledAt, now)) {
        wake = true;
      }
    }
    await this.afterSweep(sweep, now, wake);
  }

  async trace(): Promise<{ traceId: string; spans: Span[] }> {
    return this.store.spans();
  }

  async task(): Promise<TaskRecord | null> {
    return (await this.store.getTask()) ?? null;
  }

  async halt(reason?: string): Promise<TaskRecord | null> {
    const now = Date.now();
    const sweep = await this.store.sweep(now, !this.running);
    const res = await this.store.haltTask(reason ?? "Halted by operator");
    if (res.halted) await this.indexRoot(res.task);
    await this.afterSweep(sweep, now, false);
    return res.task ?? null;
  }

  async continue(): Promise<TaskRecord | null> {
    const now = Date.now();
    const sweep = await this.store.sweep(now, !this.running);
    const res = await this.store.continueTask(now);
    if (res.continued) await this.indexRoot(res.task);
    await this.afterSweep(sweep, now, res.continued);
    return res.task ?? null;
  }

  async onAlarm(): Promise<void> {
    const now = Date.now();
    const sweep = await this.store.sweep(now, !this.running);
    const dueOutbox = await this.store.hasDueOutbox(now);
    await this.afterSweep(sweep, now, false, dueOutbox);
  }

  async onConnect(socket: ActorSocket<ResonateSocketMetadata, ResonateSocketOutgoing>): Promise<void> {
    const id = socket.metadata?.promiseId ?? this.store.origin;
    if (!isValidId(id) || originOf(id) !== this.store.origin) {
      socket.send({ error: "invalid promise id" });
      socket.close(1000, "invalid promise id");
      return;
    }
    const now = Date.now();
    const sweep = await this.store.sweep(now, !this.running);
    const promise = await this.store.getInternal(id);
    if (promise && promise.state === "pending") {
      socket.setTags(id);
      socket.send({ promise });
    } else {
      socket.send(promise ? { promise } : { error: "not found" });
      socket.close(1000, promise ? "settled" : "not found");
    }
    await this.afterSweep(sweep, now, false);
  }

  async onMessage(socket: ActorSocket<ResonateSocketMetadata, ResonateSocketOutgoing>): Promise<void> {
    socket.send({ error: "read-only wait socket" });
  }

  async tick(): Promise<void> {
    this.tickScheduled = false;
    if (this.running) {
      this.pendingRun = true;
      this.pendingFlush = true;
      return;
    }

    this.running = true;
    try {
      while (true) {
        this.pendingRun = false;
        this.pendingFlush = false;

        const now = Date.now();
        const sweep = await this.store.sweep(now, false);
        await this.applySweepEffects(sweep);

        await this.flushOutbox(Date.now());
        await this.runOnce();
        await this.flushOutbox(Date.now());

        if (this.inFlight.size > 0) {
          await Promise.allSettled([...this.inFlight]);
        }

        if (!this.pendingRun && !this.pendingFlush && this.inFlight.size === 0) {
          if (!(await this.store.hasDueOutbox(Date.now()))) break;
        }
      }
    } finally {
      this.running = false;
      await this.armAlarm();
    }
  }

  private workflowOf(p: PromiseRecord): { fn: Workflow<Env>; args: unknown[] } | undefined {
    const param = p.param as { func?: unknown; args?: unknown } | undefined;
    if (!param || typeof param.func !== "string") return undefined;
    const fn = this.workflows[param.func];
    if (!fn) return undefined;
    return { fn, args: Array.isArray(param.args) ? param.args : [] };
  }

  private async applySweepEffects(sweep: {
    settled: PromiseRecord[];
    wake: boolean;
    collected: boolean;
    taskChanged: boolean;
  }): Promise<void> {
    for (const p of sweep.settled) {
      await this.unblockSockets(p);
      if (p.id === this.store.origin) await this.indexUpsert(p);
    }
    if (sweep.taskChanged && !sweep.collected && !sweep.settled.some((p) => p.id === this.store.origin)) {
      await this.indexRoot();
    }
    if (sweep.collected) {
      await this.indexDelete(this.store.origin);
      try {
        for (const ws of await this.host.getConnections()) {
          try {
            ws.close(1000, "collected");
          } catch {}
        }
      } catch {}
    }
  }

  private async afterSweep(
    sweep: { settled: PromiseRecord[]; wake: boolean; collected: boolean; taskChanged: boolean },
    _now: number,
    extraWake: boolean,
    forceFlush = false,
  ): Promise<void> {
    await this.applySweepEffects(sweep);
    await this.armAlarm();
    const needFlush = forceFlush || sweep.settled.length > 0;
    const needRun = sweep.wake || extraWake;
    if (needRun || needFlush) {
      this.requestTick(needRun, needFlush);
    }
  }

  private requestTick(run: boolean, flush: boolean): void {
    if (this.running) {
      if (run) this.pendingRun = true;
      if (flush) this.pendingFlush = true;
      return;
    }
    if (this.tickScheduled) return;
    this.tickScheduled = true;
    this.host.scheduleTick();
  }

  private track(p: Promise<void>): void {
    const tracked = p.catch(() => {}).finally(() => {
      this.inFlight.delete(tracked);
    });
    this.inFlight.add(tracked);
  }

  private async indexRoot(task?: TaskRecord): Promise<void> {
    const root = await this.store.getInternal(this.store.origin);
    if (root) await this.indexUpsert(root, task);
  }

  private async indexUpsert(p: PromiseRecord, task?: TaskRecord): Promise<void> {
    if (!this.index) return;
    const t = task ?? (await this.store.getTask());
    const func = (p.param as { func?: string } | undefined)?.func ?? null;
    const parentId = p.tags["resonate:parent"] ?? null;
    try {
      await this.index.upsert({
        id: p.id,
        binding: this.service,
        func,
        state: p.state,
        task_state: t?.state ?? null,
        last_error: t?.lastError ?? null,
        parent_id: parentId,
        created_at: p.createdAt,
        settled_at: p.settledAt ?? null,
      });
    } catch {}
  }

  private async indexDelete(id: string): Promise<void> {
    if (!this.index) return;
    try {
      await this.index.remove(id);
    } catch {}
  }

  private async runOnce(): Promise<void> {
    while (true) {
      this.pendingRun = false;
      const root = await this.store.getInternal(this.store.origin);
      if (!root || root.state !== "pending") break;
      const wf = this.workflowOf(root);
      if (!wf) {
        const fnName = (root.param as { func?: unknown } | undefined)?.func;
        if (typeof fnName === "string") {
          const res = await this.store.haltTask(`Unknown workflow function: ${fnName}`);
          await this.indexUpsert(root, res.task);
        }
        break;
      }
      if (!(await this.store.acquireTask(Date.now(), LEASE_MS))) break;
      await this.armAlarm();
      let outcome: ExecuteOutcome;
      const hb = setInterval(() => {
        this.track(
          this.store.heartbeatTask(Date.now(), LEASE_MS).then((ok) => (ok ? this.armAlarm() : undefined)),
        );
      }, Math.floor(LEASE_MS / 2));
      try {
        outcome = await executeUntilBlocked({
          store: this.store,
          now: () => Date.now(),
          env: this.env,
          service: this.service,
          workflow: wf.fn,
          args: wf.args,
          onOutbox: () => {
            this.track(this.flushOutbox(Date.now()));
          },
          onSettled: (p) => {
            this.track(
              (async () => {
                await this.unblockSockets(p);
                if (p.id === this.store.origin) await this.indexUpsert(p);
              })(),
            );
          },
        });
      } catch (e) {
        if ((await this.store.getTask())?.state === "acquired") {
          const task = await this.store.releaseTask(Date.now(), toError(e).message);
          await this.indexUpsert(root, task);
          break;
        }
        continue;
      } finally {
        clearInterval(hb);
      }
      if (outcome.kind === "halted") {
        if ((await this.store.getTask())?.state === "acquired") {
          const res = await this.store.haltTask(outcome.reason);
          await this.indexRoot(res.task);
          break;
        }
        continue;
      }
      if (outcome.kind === "blocked") {
        await this.store.suspendTask();
        if (this.pendingRun) await this.store.resumeTask(Date.now());
        else await this.indexRoot();
      }
      if (!this.pendingRun) break;
    }
  }

  private async unblockSockets(promise: PromiseRecord): Promise<void> {
    try {
      const sockets = await this.host.getConnections(promise.id);
      for (const ws of sockets) {
        try {
          ws.send({ promise });
          ws.close(1000, "settled");
        } catch {}
      }
    } catch {}
  }

  private async armAlarm(): Promise<void> {
    try {
      const at = await this.store.nextAlarm();
      if (at === undefined) this.host.alarm.delete();
      else this.host.alarm.set(at);
    } catch {}
  }

  private async flushOutbox(now: number): Promise<void> {
    const { entries, wake } = await this.store.claimOutbox(now);
    for (const entry of entries) {
      this.track(this.deliver(entry));
    }
    if (entries.length > 0 || wake) await this.armAlarm();
    if (wake) this.pendingRun = true;
  }

  private async confirmAndSettle(
    key: string,
    settle?: { id: string; state: SettledState; value: unknown; settledAt: number },
    flushAfter = false,
  ): Promise<void> {
    const now = Date.now();
    await this.store.confirmOutbox(key);
    const wake = settle
      ? await this.store.settlePromiseExternal(settle.id, settle.state, settle.value, settle.settledAt, now)
      : false;
    if (flushAfter) this.pendingFlush = true;
    await this.armAlarm();
    if (wake) this.pendingRun = true;
  }

  private async deliver(entry: OutboxEntry): Promise<void> {
    const target = parseDoAddress(entry.address);
    const stub = target ? this.peers(target.binding, target.name) : undefined;
    if (!target || !stub) {
      const p = entry.payload as { id?: string };
      const reason = !target ? `Invalid target address: ${entry.address}` : `Missing actor binding: ${target.binding}`;
      await this.confirmAndSettle(
        entry.key,
        p.id && entry.kind !== "execute" ? { id: p.id, state: "rejected", value: reason, settledAt: Date.now() } : undefined,
      );
      return;
    }
    try {
      if (entry.kind === "create") {
        if (typeof stub.create !== "function") throw new Error(`Target actor ${target.binding} does not support create()`);
        const res = await stub.create(entry.payload as CreateMsg);
        await this.confirmAndSettle(
          entry.key,
          res.state !== "pending"
            ? { id: res.id, state: res.state, value: res.value, settledAt: res.settledAt ?? Date.now() }
            : undefined,
          true,
        );
      } else if (entry.kind === "registerCallback") {
        if (typeof stub.registerCallback !== "function") {
          throw new Error(`Target actor ${target.binding} does not support registerCallback()`);
        }
        const p = entry.payload as { id: string; address: string };
        const res = await stub.registerCallback(p);
        await this.confirmAndSettle(
          entry.key,
          !res
            ? { id: p.id, state: "rejected", value: "External promise not found", settledAt: Date.now() }
            : res.state !== "pending"
              ? { id: res.id, state: res.state, value: res.value, settledAt: res.settledAt ?? Date.now() }
              : undefined,
        );
      } else {
        await stub.execute(entry.payload as ExecuteMsg);
        await this.confirmAndSettle(entry.key);
      }
    } catch (e) {
      if (entry.exhausted) {
        const p = entry.payload as { id?: string };
        const reason = `Delivery failed: ${toError(e).message}`;
        await this.confirmAndSettle(
          entry.key,
          p.id && entry.kind !== "execute" ? { id: p.id, state: "rejected", value: reason, settledAt: Date.now() } : undefined,
        );
      } else {
        await this.armAlarm();
      }
    }
  }
}

export function defaultIndexClient(): IndexClient {
  return ResonateIndex.get("default");
}
