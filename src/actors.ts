import { eq } from "drizzle-orm";
import { sqliteTable, text } from "drizzle-orm/sqlite-core";
import { Actor, Ephemeral, Interleave, type ActorContext, type ActorSocket } from "terse-sdk/actor";
import { drizzle, type DurableActorsDatabase } from "terse-sdk/drizzle";
import {
  ResonateIndex,
  ResonateRuntime,
  options,
  type Context,
  type CreateMsg,
  type ExecuteMsg,
  type PeerResolver,
  type PromiseRecord,
  type RegisterCallbackMsg,
  type ResonateSocketMetadata,
  type ResonateSocketOutgoing,
  type SettleMsg,
  type Span,
  type TaskRecord,
  type Workflow,
} from "./resonate/index.js";

export { ResonateIndex };

type Env = Record<string, unknown>;

const resolvePeer: PeerResolver = (binding, name) => {
  switch (binding) {
    case "APP":
      return AppService.get(name);
    case "MATH":
      return MathService.get(name);
    case "CALLER":
      return CallerDo.get(name);
    default:
      return undefined;
  }
};

const callerCallbacks = sqliteTable("__caller_callbacks", {
  wfId: text("wf_id").primaryKey(),
  promiseJson: text("promise_json").notNull(),
});

const callerSchema = { callerCallbacks };

export class CallerDo extends Actor {
  @Ephemeral private readonly orm: DurableActorsDatabase<typeof callerSchema>;

  constructor(context: ActorContext) {
    super(context);
    this.db.exec(
      "CREATE TABLE IF NOT EXISTS __caller_callbacks (wf_id TEXT PRIMARY KEY, promise_json TEXT NOT NULL)",
    );
    this.orm = drizzle(this.db, { schema: callerSchema });
  }

  @Interleave
  async execute(req?: ExecuteMsg): Promise<void> {
    if (req?.promise) {
      const promiseJson = JSON.stringify(req.promise);
      await this.orm
        .insert(callerCallbacks)
        .values({ wfId: req.promise.id, promiseJson })
        .onConflictDoUpdate({
          target: callerCallbacks.wfId,
          set: { promiseJson },
        });
    }
  }

  @Interleave
  async startAndWatch(wfId: string, func?: string, args?: unknown[]): Promise<{ reg: PromiseRecord | null }> {
    const stub = MathService.get(wfId);
    if (func) await stub.create({ param: { func, args: args ?? [] } });
    const reg = await stub.registerCallback({ address: `do://CALLER/${this.id}` });
    return { reg };
  }

  @Interleave
  async getReceived(wfId: string): Promise<{ received: PromiseRecord | null }> {
    const [row] = await this.orm
      .select()
      .from(callerCallbacks)
      .where(eq(callerCallbacks.wfId, wfId));
    return { received: row ? (JSON.parse(row.promiseJson) as PromiseRecord) : null };
  }
}

const mathWorkflows: Record<string, Workflow<Env>> = {
  *double(ctx: Context<Env>, x: number) {
    return yield* ctx.run(() => x * 2);
  },

  *slowDouble(ctx: Context<Env>, x: number) {
    yield* ctx.sleep(150);
    return yield* ctx.run(() => x * 2);
  },

  *fib(ctx: Context<Env>, n: number): Generator<any, number, any> {
    if (n <= 1) return n;
    const a = yield* ctx.beginRpc<number>("fib", n - 1);
    const b = yield* ctx.beginRpc<number>("fib", n - 2);
    const [x, y] = yield* ctx.all([a, b]);
    return x + y;
  },

  *fibMemo(ctx: Context<Env>, n: number): Generator<any, number, any> {
    if (n <= 1) return n;
    const a = yield* ctx.beginRpc<number>("fibMemo", n - 1, options({ id: `fib-memo-${n - 1}` }));
    const b = yield* ctx.beginRpc<number>("fibMemo", n - 2, options({ id: `fib-memo-${n - 2}` }));
    const [x, y] = yield* ctx.all([a, b]);
    return x + y;
  },
};

export class MathService extends Actor<ResonateSocketMetadata, unknown, ResonateSocketOutgoing> {
  @Ephemeral private readonly engine: ResonateRuntime<Env>;

  constructor(context: ActorContext) {
    super(context);
    this.engine = new ResonateRuntime(
      {
        id: this.id,
        db: this.db,
        alarm: this.alarm,
        getConnections: (tag) => this.getConnections(tag),
        scheduleTick: () => {
          void MathService.get(this.id).tick().catch(() => {});
        },
      },
      {
        service: "MATH",
        workflows: mathWorkflows,
        peers: resolvePeer,
        index: ResonateIndex.get("default"),
      },
    );
  }

  @Interleave
  async describe(): Promise<{ functions: string[] }> {
    return this.engine.describe();
  }

  @Interleave
  async create(req: CreateMsg): Promise<PromiseRecord> {
    return this.engine.create(req);
  }

  @Interleave
  async get(id?: string): Promise<PromiseRecord | null> {
    return this.engine.get(id);
  }

  @Interleave
  async settle(req: SettleMsg): Promise<PromiseRecord | null> {
    return this.engine.settle(req);
  }

  @Interleave
  async registerCallback(req: RegisterCallbackMsg): Promise<PromiseRecord | null> {
    return this.engine.registerCallback(req);
  }

  @Interleave
  async execute(req?: ExecuteMsg): Promise<void> {
    return this.engine.execute(req);
  }

  @Interleave
  async trace(): Promise<{ traceId: string; spans: Span[] }> {
    return this.engine.trace();
  }

  @Interleave
  async task(): Promise<TaskRecord | null> {
    return this.engine.task();
  }

  @Interleave
  async halt(reason?: string): Promise<TaskRecord | null> {
    return this.engine.halt(reason);
  }

  @Interleave
  async continue(): Promise<TaskRecord | null> {
    return this.engine.continue();
  }

  @Interleave
  async tick(): Promise<void> {
    return this.engine.tick();
  }

  async onAlarm(): Promise<void> {
    return this.engine.onAlarm();
  }

  async onConnect(socket: ActorSocket<ResonateSocketMetadata, ResonateSocketOutgoing>): Promise<void> {
    return this.engine.onConnect(socket);
  }

  async onMessage(socket: ActorSocket<ResonateSocketMetadata, ResonateSocketOutgoing>): Promise<void> {
    return this.engine.onMessage(socket);
  }
}

const appWorkflows: Record<string, Workflow<Env>> = {
  *countdown(ctx: Context<Env>, n: number, delayMs: number) {
    const steps: number[] = [];
    for (let i = n; i > 0; i--) {
      const v = yield* ctx.run(() => i);
      steps.push(v);
      yield* ctx.sleep(delayMs);
    }
    return steps;
  },

  *fanout(ctx: Context<Env>, xs: number[]) {
    const handles = [];
    for (const x of xs) handles.push(yield* ctx.beginRpc<number>("slowDouble", x, options({ target: "do://MATH" })));
    return yield* ctx.all(handles);
  },

  *approval(ctx: Context<Env>) {
    const p = yield* ctx.promise<string>({ id: "approve", timeout: 300_000 });
    const decision = yield* p;
    return `approved:${decision}`;
  },

  *rpcOverride(ctx: Context<Env>, childId: string, x: number) {
    return yield* ctx.rpc<number>("slowDouble", x, options({ id: childId, target: "do://MATH" }));
  },

  *parallelInternal(ctx: Context<Env>, xs: number[]) {
    const handles = [];
    for (const x of xs) {
      handles.push(
        yield* ctx.beginRun(async () => {
          await new Promise((r) => setTimeout(r, 20));
          return x * 3;
        }),
      );
    }
    return yield* ctx.all(handles);
  },

  *fooBarBaz(ctx: Context<Env>, count: number) {
    const bars = [];
    for (let i = 1; i <= count; i++) {
      bars.push(
        yield* ctx.beginRun(function* bar(bctx: Context<Env>, n: number) {
          yield* bctx.beginRun(async () => {
            await new Promise((r) => setTimeout(r, 40 + (n % 5) * 30));
            return `bg-${n}`;
          });
          const baz = yield* bctx.beginRun(function* bazFn(zctx: Context<Env>) {
            const internal = yield* zctx.beginRun(async () => {
              await new Promise((r) => setTimeout(r, 20 + (n % 4) * 25));
              return n * 10;
            });
            const rpc = yield* zctx.beginRpc<number>("double", n, options({ target: "do://MATH" }));
            const rv = yield* rpc;
            const iv = yield* internal;
            return rv + iv;
          });
          return yield* baz;
        }, i),
      );
    }
    return yield* ctx.all(bars);
  },
};

export class AppService extends Actor<ResonateSocketMetadata, unknown, ResonateSocketOutgoing> {
  @Ephemeral private readonly engine: ResonateRuntime<Env>;

  constructor(context: ActorContext) {
    super(context);
    this.engine = new ResonateRuntime(
      {
        id: this.id,
        db: this.db,
        alarm: this.alarm,
        getConnections: (tag) => this.getConnections(tag),
        scheduleTick: () => {
          void AppService.get(this.id).tick().catch(() => {});
        },
      },
      {
        service: "APP",
        workflows: appWorkflows,
        peers: resolvePeer,
        index: ResonateIndex.get("default"),
      },
    );
  }

  @Interleave
  async describe(): Promise<{ functions: string[] }> {
    return this.engine.describe();
  }

  @Interleave
  async create(req: CreateMsg): Promise<PromiseRecord> {
    return this.engine.create(req);
  }

  @Interleave
  async get(id?: string): Promise<PromiseRecord | null> {
    return this.engine.get(id);
  }

  @Interleave
  async settle(req: SettleMsg): Promise<PromiseRecord | null> {
    return this.engine.settle(req);
  }

  @Interleave
  async registerCallback(req: RegisterCallbackMsg): Promise<PromiseRecord | null> {
    return this.engine.registerCallback(req);
  }

  @Interleave
  async execute(req?: ExecuteMsg): Promise<void> {
    return this.engine.execute(req);
  }

  @Interleave
  async trace(): Promise<{ traceId: string; spans: Span[] }> {
    return this.engine.trace();
  }

  @Interleave
  async task(): Promise<TaskRecord | null> {
    return this.engine.task();
  }

  @Interleave
  async halt(reason?: string): Promise<TaskRecord | null> {
    return this.engine.halt(reason);
  }

  @Interleave
  async continue(): Promise<TaskRecord | null> {
    return this.engine.continue();
  }

  @Interleave
  async tick(): Promise<void> {
    return this.engine.tick();
  }

  async onAlarm(): Promise<void> {
    return this.engine.onAlarm();
  }

  async onConnect(socket: ActorSocket<ResonateSocketMetadata, ResonateSocketOutgoing>): Promise<void> {
    return this.engine.onConnect(socket);
  }

  async onMessage(socket: ActorSocket<ResonateSocketMetadata, ResonateSocketOutgoing>): Promise<void> {
    return this.engine.onMessage(socket);
  }
}
