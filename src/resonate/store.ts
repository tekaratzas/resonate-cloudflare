import { and, asc, eq, isNotNull, lte, ne, notInArray, sql } from "drizzle-orm";
import type { SqliteRemoteDatabase } from "drizzle-orm/sqlite-proxy";
import { parentOf } from "./id.js";
import {
  STORE_MIGRATION_STATEMENTS,
  callbackExternal,
  callbackInternal,
  outbox,
  promiseExternal,
  promiseInternal,
  storeSchema,
  task,
} from "./schema.js";

export type PromiseState = "pending" | "resolved" | "rejected" | "rejected_canceled" | "rejected_timedout";
export type SettledState = Exclude<PromiseState, "pending">;
export type TaskState = "pending" | "acquired" | "suspended" | "halted" | "fulfilled";

export interface TaskRecord {
  state: TaskState;
  retries: number;
  retryLimit: number;
  retryTimeoutAt?: number;
  leaseTimeoutAt?: number;
  lastError?: string;
}

export type SpanKind = "workflow" | "run" | "sleep" | "promise" | "rpc";

export interface Span {
  traceId: string;
  spanId: string;
  parentSpanId?: string;
  peerSpanId?: string;
  peerBinding?: string;
  operation: string;
  kind: SpanKind;
  state: PromiseState;
  startTime: number;
  finishTime?: number;
  param?: unknown;
  value?: unknown;
  tags: Record<string, string>;
  attempts?: number;
  lastError?: string;
}

export interface PromiseRecord {
  id: string;
  state: PromiseState;
  param?: unknown;
  value?: unknown;
  tags: Record<string, string>;
  timeoutAt: number;
  createdAt: number;
  settledAt?: number;
  attempts?: number;
  nextAttemptAt?: number;
  lastError?: string;
}

type OutboxKind = "create" | "registerCallback" | "execute";

export interface OutboxEntry {
  key: string;
  kind: OutboxKind;
  address: string;
  payload: unknown;
  exhausted: boolean;
}

export type StoreDb = SqliteRemoteDatabase<typeof storeSchema>;

export interface ExecLike {
  exec(sql: string, ...bindings: any[]): unknown;
}

type InternalRow = typeof promiseInternal.$inferSelect;
type ExternalRow = typeof promiseExternal.$inferSelect;
type TaskRow = typeof task.$inferSelect;

export const MIGRATION = STORE_MIGRATION_STATEMENTS.join(";\n");

const outboxReadyCondition = () =>
  sql`${outbox.state} = 1 AND ${outbox.nextAttemptAt} IS NOT NULL AND NOT (
    ${outbox.kind} = 'registerCallback'
    AND EXISTS (
      SELECT 1 FROM __resonate_v1_outbox c
      WHERE c.key = 'create:' || substr(${outbox.key}, 10) AND c.state = 1
    )
  )`;

function toJson(v: unknown): string | null {
  return v === undefined ? null : (JSON.stringify(v) ?? null);
}

function recordOf(r: InternalRow | ExternalRow): PromiseRecord {
  const rec: PromiseRecord = {
    id: r.id,
    state: r.state as PromiseState,
    tags: JSON.parse(r.tags),
    timeoutAt: r.timeoutAt,
    createdAt: r.createdAt,
  };
  if (r.param !== null) rec.param = JSON.parse(r.param);
  if (r.value !== null) rec.value = JSON.parse(r.value);
  if (r.settledAt !== null) rec.settledAt = r.settledAt;
  if ("attempts" in r && r.attempts) rec.attempts = r.attempts;
  if ("nextAttemptAt" in r && r.nextAttemptAt != null) rec.nextAttemptAt = r.nextAttemptAt;
  if ("lastError" in r && r.lastError != null) rec.lastError = r.lastError;
  return rec;
}

function taskOf(r: TaskRow): TaskRecord {
  const t: TaskRecord = { state: r.state as TaskState, retries: r.retries, retryLimit: r.retryLimit };
  if (r.retryTimeoutAt !== null) t.retryTimeoutAt = r.retryTimeoutAt;
  if (r.leaseTimeoutAt !== null) t.leaseTimeoutAt = r.leaseTimeoutAt;
  if (r.lastError !== null) t.lastError = r.lastError;
  return t;
}

export function backoffMs(attempts: number): number {
  return 1_000 * Math.min(2 ** Math.max(0, attempts), 60);
}

export class Store {
  constructor(
    private db: StoreDb,
    readonly origin: string,
    private retentionMs = 86_400_000,
    private maxOutboxAttempts = 12,
    private retryLimit = 5,
  ) {}

  static migrate(rawDb: ExecLike): void {
    for (const statement of STORE_MIGRATION_STATEMENTS) {
      rawDb.exec(statement);
    }
  }

  async createPromiseInternal(
    id: string,
    param: unknown,
    tags: Record<string, string>,
    timeoutAt: number,
    now: number,
  ): Promise<{ promise: PromiseRecord; created: boolean }> {
    const expired = timeoutAt <= now;
    const isTimer = tags["resonate:timer"] === "true";
    const state: PromiseState = !expired ? "pending" : isTimer ? "resolved" : "rejected_timedout";
    const [row] = await this.db
      .insert(promiseInternal)
      .values({
        id,
        state,
        param: toJson(param),
        value: null,
        tags: JSON.stringify(tags),
        timeoutAt,
        createdAt: Math.min(timeoutAt, now),
        settledAt: expired ? timeoutAt : null,
      })
      .onConflictDoNothing()
      .returning();
    if (!row) return { promise: (await this.getInternal(id))!, created: false };

    const hasFunc = param !== null && typeof param === "object" && typeof (param as { func?: unknown }).func === "string";
    if (id === this.origin && hasFunc) {
      await this.db
        .insert(task)
        .values({
          id: 1,
          state: state === "pending" ? "pending" : "fulfilled",
          retries: 0,
          retryLimit: this.retryLimit,
          retryTimeoutAt: state === "pending" ? now : null,
          leaseTimeoutAt: null,
          lastError: null,
        })
        .onConflictDoNothing();
    }
    return { promise: recordOf(row), created: true };
  }

  async createPromiseExternal(
    id: string,
    param: unknown,
    tags: Record<string, string>,
    timeoutAt: number,
    now: number,
    address: string,
  ): Promise<PromiseRecord> {
    const [row] = await this.db
      .insert(promiseExternal)
      .values({
        id,
        state: "pending",
        param: toJson(param),
        value: null,
        tags: JSON.stringify(tags),
        timeoutAt,
        createdAt: now,
        settledAt: null,
      })
      .onConflictDoNothing()
      .returning();
    if (!row) return (await this.getExternal(id))!;
    await this.enqueueOutbox(`create:${id}`, "create", address, { id, param, tags, timeoutAt }, now);
    return recordOf(row);
  }

  async settlePromiseInternal(
    id: string,
    state: SettledState,
    value: unknown,
    now: number,
  ): Promise<{ promise: PromiseRecord | undefined; transitioned: boolean; wake: boolean }> {
    const [row] = await this.db
      .update(promiseInternal)
      .set({
        state,
        value: toJson(value),
        settledAt: now,
        nextAttemptAt: null,
      })
      .where(and(eq(promiseInternal.id, id), eq(promiseInternal.state, "pending")))
      .returning();
    if (!row) return { promise: await this.getInternal(id), transitioned: false, wake: false };
    const promise = recordOf(row);
    if (id === this.origin) await this.fulfillTask();
    await this.enqueueCallbacksExternal(promise, now);
    const consumed = await this.consumeCallbackInternal(id);
    if (consumed) await this.resumeTask(now);
    const t = await this.getTask();
    return { promise, transitioned: true, wake: consumed && t?.state !== "halted" };
  }

  async settlePromiseExternal(
    id: string,
    state: SettledState,
    value: unknown,
    settledAt: number,
    now = settledAt,
  ): Promise<boolean> {
    const [row] = await this.db
      .update(promiseExternal)
      .set({
        state,
        value: toJson(value),
        settledAt,
      })
      .where(and(eq(promiseExternal.id, id), eq(promiseExternal.state, "pending")))
      .returning();
    await this.confirmOutbox(`create:${id}`);
    await this.confirmOutbox(`register:${id}`);
    if (!row) return false;
    const consumed = await this.consumeCallbackInternal(id);
    if (consumed) await this.resumeTask(now);
    const t = await this.getTask();
    return consumed && t?.state !== "halted";
  }

  async registerCallbackExternal(awaitedId: string, address: string): Promise<PromiseRecord | undefined> {
    const promise = await this.getInternal(awaitedId);
    if (!promise) return undefined;
    if (promise.state === "pending") {
      await this.db
        .insert(callbackExternal)
        .values({ awaitedId, address })
        .onConflictDoNothing();
    }
    return promise;
  }

  async registerCallbackInternal(awaitedId: string): Promise<void> {
    await this.db.insert(callbackInternal).values({ awaitedId }).onConflictDoNothing();
  }

  async awaitExternal(awaitedId: string, targetAddress: string, selfAddress: string, now: number): Promise<void> {
    await this.registerCallbackInternal(awaitedId);
    await this.enqueueOutbox(`register:${awaitedId}`, "registerCallback", targetAddress, { id: awaitedId, address: selfAddress }, now);
  }

  async clearCallbacksInternal(): Promise<void> {
    await this.db.delete(callbackInternal);
  }

  async getInternal(id: string): Promise<PromiseRecord | undefined> {
    const [r] = await this.db.select().from(promiseInternal).where(eq(promiseInternal.id, id));
    return r ? recordOf(r) : undefined;
  }

  async getExternal(id: string): Promise<PromiseRecord | undefined> {
    const [r] = await this.db.select().from(promiseExternal).where(eq(promiseExternal.id, id));
    return r ? recordOf(r) : undefined;
  }

  async getTask(): Promise<TaskRecord | undefined> {
    const [r] = await this.db.select().from(task).where(eq(task.id, 1));
    return r ? taskOf(r) : undefined;
  }

  async acquireTask(now: number, leaseMs: number): Promise<boolean> {
    const rows = await this.db
      .update(task)
      .set({ state: "acquired", retryTimeoutAt: null, leaseTimeoutAt: now + leaseMs })
      .where(and(eq(task.id, 1), eq(task.state, "pending"), sql`${task.retries} < ${task.retryLimit}`))
      .returning({ id: task.id });
    return rows.length > 0;
  }

  async heartbeatTask(now: number, leaseMs: number): Promise<boolean> {
    const rows = await this.db
      .update(task)
      .set({ leaseTimeoutAt: now + leaseMs })
      .where(and(eq(task.id, 1), eq(task.state, "acquired")))
      .returning({ id: task.id });
    return rows.length > 0;
  }

  async suspendTask(): Promise<void> {
    await this.db
      .update(task)
      .set({ state: "suspended", retries: 0, retryTimeoutAt: null, leaseTimeoutAt: null, lastError: null })
      .where(and(eq(task.id, 1), eq(task.state, "acquired")));
  }

  async resumeTask(now: number): Promise<boolean> {
    const rows = await this.db
      .update(task)
      .set({ state: "pending", retryTimeoutAt: now })
      .where(and(eq(task.id, 1), eq(task.state, "suspended")))
      .returning({ id: task.id });
    return rows.length > 0;
  }

  async releaseTask(now: number, reason: string): Promise<TaskRecord | undefined> {
    const cur = await this.getTask();
    if (!cur || cur.state === "fulfilled" || cur.state === "halted") return cur;
    const nextRetries = cur.retries + 1;
    const exhausted = nextRetries >= cur.retryLimit;
    const [row] = await this.db
      .update(task)
      .set({
        state: exhausted ? "halted" : "pending",
        retries: nextRetries,
        retryTimeoutAt: exhausted ? null : now + backoffMs(cur.retries),
        leaseTimeoutAt: null,
        lastError: reason,
      })
      .where(and(eq(task.id, 1), notInArray(task.state, ["fulfilled", "halted"])))
      .returning();
    return row ? taskOf(row) : await this.getTask();
  }

  async haltTask(reason?: string): Promise<{ halted: boolean; task?: TaskRecord }> {
    const [row] = await this.db
      .update(task)
      .set({
        state: "halted",
        retryTimeoutAt: null,
        leaseTimeoutAt: null,
        lastError: sql`COALESCE(${reason ?? null}, ${task.lastError})`,
      })
      .where(and(eq(task.id, 1), notInArray(task.state, ["fulfilled", "halted"])))
      .returning();
    return row ? { halted: true, task: taskOf(row) } : { halted: false, task: await this.getTask() };
  }

  async continueTask(now: number): Promise<{ continued: boolean; task?: TaskRecord }> {
    const root = await this.getInternal(this.origin);
    if (!root || root.state !== "pending") return { continued: false, task: await this.getTask() };
    const [row] = await this.db
      .update(task)
      .set({ state: "pending", retries: 0, retryTimeoutAt: now, leaseTimeoutAt: null, lastError: null })
      .where(and(eq(task.id, 1), eq(task.state, "halted")))
      .returning();
    if (!row) return { continued: false, task: await this.getTask() };
    await this.db
      .update(promiseInternal)
      .set({ attempts: 0, nextAttemptAt: null, lastError: null })
      .where(eq(promiseInternal.state, "pending"));
    return { continued: true, task: taskOf(row) };
  }

  async scheduleRetry(id: string, nextAttemptAt: number | null, lastError: string): Promise<void> {
    await this.db
      .update(promiseInternal)
      .set({
        attempts: sql`${promiseInternal.attempts} + 1`,
        nextAttemptAt,
        lastError,
      })
      .where(and(eq(promiseInternal.id, id), eq(promiseInternal.state, "pending")));
  }

  async claimOutbox(now: number): Promise<{ entries: OutboxEntry[]; wake: boolean }> {
    const rows = await this.db
      .select()
      .from(outbox)
      .where(and(outboxReadyCondition(), lte(outbox.nextAttemptAt, now)))
      .orderBy(asc(outbox.nextAttemptAt), asc(outbox.key));

    const entries: OutboxEntry[] = [];
    let wake = false;
    for (const r of rows) {
      const payload = JSON.parse(r.payload) as { id?: string };
      if (r.attempts >= this.maxOutboxAttempts) {
        await this.confirmOutbox(r.key);
        if (payload.id && (r.kind === "create" || r.kind === "registerCallback")) {
          if (await this.settlePromiseExternal(payload.id, "rejected", "Outbox delivery exhausted", now)) wake = true;
        }
        continue;
      }
      const nextAttempts = r.attempts + 1;
      const nextAt = now + backoffMs(r.attempts);
      await this.db
        .update(outbox)
        .set({ attempts: nextAttempts, nextAttemptAt: nextAt })
        .where(eq(outbox.key, r.key));
      entries.push({
        key: r.key,
        kind: r.kind as OutboxKind,
        address: r.address,
        payload,
        exhausted: nextAttempts >= this.maxOutboxAttempts,
      });
    }
    return { entries, wake };
  }

  async confirmOutbox(key: string): Promise<void> {
    await this.db
      .update(outbox)
      .set({ state: 2, nextAttemptAt: null })
      .where(eq(outbox.key, key));
  }

  async hasDueOutbox(now: number): Promise<boolean> {
    const [row] = await this.db
      .select({ key: outbox.key })
      .from(outbox)
      .where(and(outboxReadyCondition(), lte(outbox.nextAttemptAt, now)))
      .limit(1);
    return row !== undefined;
  }

  async sweep(
    now: number,
    canCollect = true,
  ): Promise<{ settled: PromiseRecord[]; wake: boolean; collected: boolean; taskChanged: boolean }> {
    const due = await this.db
      .update(promiseInternal)
      .set({
        state: sql`CASE WHEN json_extract(${promiseInternal.tags}, '$."resonate:timer"') = 'true' THEN 'resolved' ELSE 'rejected_timedout' END`,
        settledAt: sql`${promiseInternal.timeoutAt}`,
        nextAttemptAt: null,
      })
      .where(and(eq(promiseInternal.state, "pending"), lte(promiseInternal.timeoutAt, now)))
      .returning();

    let wake = false;
    let taskChanged = false;
    const settled: PromiseRecord[] = [];

    for (const r of due) {
      const p = recordOf(r);
      settled.push(p);
      if (p.id === this.origin) {
        await this.fulfillTask();
        taskChanged = true;
      }
      await this.enqueueCallbacksExternal(p, now);
      if (await this.consumeCallbackInternal(p.id)) {
        if (await this.resumeTask(now)) taskChanged = true;
        if ((await this.getTask())?.state !== "halted") wake = true;
      }
    }

    const dueRetries = await this.db
      .update(promiseInternal)
      .set({ nextAttemptAt: null })
      .where(
        and(
          eq(promiseInternal.state, "pending"),
          isNotNull(promiseInternal.nextAttemptAt),
          lte(promiseInternal.nextAttemptAt, now),
        ),
      )
      .returning({ id: promiseInternal.id });

    for (const r of dueRetries) {
      await this.consumeCallbackInternal(r.id);
      if (await this.resumeTask(now)) taskChanged = true;
      if ((await this.getTask())?.state !== "halted") wake = true;
    }

    const t = await this.getTask();
    if (t) {
      if (t.state === "acquired" && t.leaseTimeoutAt !== undefined && t.leaseTimeoutAt <= now) {
        await this.releaseTask(now, "Task lease expired");
        taskChanged = true;
      } else if (t.state === "pending" && t.retryTimeoutAt !== undefined && t.retryTimeoutAt <= now) {
        wake = true;
      }
    }

    let collected = false;
    const root = canCollect ? await this.getInternal(this.origin) : undefined;
    if (root && root.state !== "pending" && root.settledAt !== undefined && root.settledAt + this.retentionMs <= now) {
      const [pendingOutbox] = await this.db
        .select({ key: outbox.key })
        .from(outbox)
        .where(outboxReadyCondition())
        .limit(1);
      if (!pendingOutbox) {
        await this.db.delete(promiseInternal);
        await this.db.delete(promiseExternal);
        await this.db.delete(callbackInternal);
        await this.db.delete(callbackExternal);
        await this.db.delete(outbox);
        await this.db.delete(task);
        collected = true;
      }
    }

    return { settled, wake, collected, taskChanged };
  }

  async nextAlarm(): Promise<number | undefined> {
    const [a] = await this.db
      .select({ v: sql<number | null>`MIN(${promiseInternal.timeoutAt})` })
      .from(promiseInternal)
      .where(eq(promiseInternal.state, "pending"));
    const [b] = await this.db
      .select({ v: sql<number | null>`MIN(${promiseInternal.nextAttemptAt})` })
      .from(promiseInternal)
      .where(and(eq(promiseInternal.state, "pending"), isNotNull(promiseInternal.nextAttemptAt)));
    const [c] = await this.db
      .select({ v: sql<number | null>`MIN(${outbox.nextAttemptAt})` })
      .from(outbox)
      .where(outboxReadyCondition());
    const [d] = await this.db
      .select({ v: task.retryTimeoutAt })
      .from(task)
      .where(and(eq(task.state, "pending"), isNotNull(task.retryTimeoutAt)));
    const [e] = await this.db
      .select({ v: task.leaseTimeoutAt })
      .from(task)
      .where(and(eq(task.state, "acquired"), isNotNull(task.leaseTimeoutAt)));
    const [pendingOutbox] = await this.db
      .select({ key: outbox.key })
      .from(outbox)
      .where(outboxReadyCondition())
      .limit(1);
    let fVal: number | null = null;
    if (!pendingOutbox) {
      const [f] = await this.db
        .select({ v: sql<number | null>`${promiseInternal.settledAt} + ${this.retentionMs}` })
        .from(promiseInternal)
        .where(
          and(
            eq(promiseInternal.id, this.origin),
            ne(promiseInternal.state, "pending"),
            isNotNull(promiseInternal.settledAt),
          ),
        );
      fVal = f?.v ?? null;
    }

    const vals = [a?.v, b?.v, c?.v, d?.v, e?.v, fVal].filter((v): v is number => v !== null && v !== undefined);
    return vals.length ? Math.min(...vals) : undefined;
  }

  async spans(): Promise<{ traceId: string; spans: Span[] }> {
    const internal = (
      await this.db
        .select()
        .from(promiseInternal)
        .orderBy(asc(promiseInternal.createdAt), asc(promiseInternal.id))
    ).map(recordOf);
    const external = (
      await this.db
        .select()
        .from(promiseExternal)
        .orderBy(asc(promiseExternal.createdAt), asc(promiseExternal.id))
    ).map(recordOf);
    const root = internal.find((p) => p.id === this.origin);
    const traceId = root?.tags["resonate:trace"] ?? this.origin;
    const spans: Span[] = [];

    for (const p of internal) {
      const isRoot = p.id === this.origin;
      const func = (p.param as { func?: string } | undefined)?.func;
      const kind: SpanKind =
        p.tags["resonate:timer"] === "true"
          ? "sleep"
          : p.tags["resonate:external"] === "true"
            ? "promise"
            : isRoot && func
              ? "workflow"
              : "run";
      spans.push({
        traceId,
        spanId: p.id,
        parentSpanId: isRoot ? p.tags["resonate:parent"] : parentOf(p.id),
        operation: kind === "workflow" ? (func ?? "workflow") : kind,
        kind,
        state: p.state,
        startTime: p.createdAt,
        finishTime: p.settledAt,
        param: p.param,
        value: p.value,
        tags: p.tags,
        attempts: p.attempts,
        lastError: p.lastError,
      });
    }

    for (const p of external) {
      const func = (p.param as { func?: string } | undefined)?.func;
      const target = p.tags["resonate:target"];
      const peerBinding = target?.startsWith("do://") ? target.slice(5) : undefined;
      spans.push({
        traceId: p.tags["resonate:trace"] ?? traceId,
        spanId: `${this.origin}->${p.id}`,
        parentSpanId: p.tags["resonate:parent"] ?? this.origin,
        peerSpanId: p.id,
        peerBinding,
        operation: func ?? "rpc",
        kind: "rpc",
        state: p.state,
        startTime: p.createdAt,
        finishTime: p.settledAt,
        param: p.param,
        value: p.value,
        tags: p.tags,
      });
    }

    spans.sort((a, b) => a.startTime - b.startTime || a.spanId.localeCompare(b.spanId));
    return { traceId, spans };
  }

  private async fulfillTask(): Promise<void> {
    await this.db
      .update(task)
      .set({ state: "fulfilled", retries: 0, retryTimeoutAt: null, leaseTimeoutAt: null })
      .where(and(eq(task.id, 1), ne(task.state, "fulfilled")));
  }

  private async consumeCallbackInternal(awaitedId: string): Promise<boolean> {
    const rows = await this.db
      .delete(callbackInternal)
      .where(eq(callbackInternal.awaitedId, awaitedId))
      .returning({ awaitedId: callbackInternal.awaitedId });
    return rows.length > 0;
  }

  private async enqueueCallbacksExternal(promise: PromiseRecord, now: number): Promise<void> {
    const cbs = await this.db
      .delete(callbackExternal)
      .where(eq(callbackExternal.awaitedId, promise.id))
      .returning({ address: callbackExternal.address });
    for (const cb of cbs) {
      await this.enqueueOutbox(`execute:${promise.id}:${cb.address}`, "execute", cb.address, { promise }, now);
    }
  }

  private async enqueueOutbox(
    key: string,
    kind: OutboxKind,
    address: string,
    payload: unknown,
    now: number,
  ): Promise<void> {
    await this.db
      .insert(outbox)
      .values({
        key,
        kind,
        address,
        payload: JSON.stringify(payload),
        state: 1,
        nextAttemptAt: now,
        attempts: 0,
      })
      .onConflictDoNothing();
  }
}
