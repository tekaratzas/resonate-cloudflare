import { and, asc, desc, eq, inArray, isNotNull, isNull, like, or, sql, type SQL } from "drizzle-orm";
import { Actor, Ephemeral, type ActorContext } from "terse-sdk/actor";
import { drizzle, type DurableActorsDatabase } from "terse-sdk/drizzle";
import { INDEX_MIGRATION_STATEMENTS, indexSchema, resonateIndex } from "./schema.js";
import type { TaskState } from "./store.js";

export interface IndexRow {
  id: string;
  binding: string;
  func: string | null;
  state: string;
  task_state: TaskState | null;
  last_error: string | null;
  parent_id: string | null;
  created_at: number;
  settled_at: number | null;
}

export interface FuncStat {
  binding: string;
  func: string;
  total: number;
  pending: number;
  resolved: number;
  failed: number;
  avg_ms: number | null;
  last_run_at: number | null;
}

export interface OverviewCounts {
  total: number;
  roots: number | null;
  halted: number | null;
  pending: number | null;
  resolved: number | null;
  failed: number | null;
  avg_ms: number | null;
}

export interface OverviewResult {
  counts: OverviewCounts;
  halted: IndexRow[];
  failed: IndexRow[];
  pending: IndexRow[];
}

export interface RunsQuery {
  state?: string;
  binding?: string;
  func?: string;
  q?: string;
  roots?: boolean;
  limit?: number;
  offset?: number;
}

export interface RunsResult {
  total: number;
  runs: IndexRow[];
  funcs: string[];
}

const FAILED_STATES = ["rejected", "rejected_canceled", "rejected_timedout"] as const;

type DbIndexRow = typeof resonateIndex.$inferSelect;

function toIndexRow(r: DbIndexRow): IndexRow {
  return {
    id: r.id,
    binding: r.binding,
    func: r.func,
    state: r.state,
    task_state: r.taskState as TaskState | null,
    last_error: r.lastError,
    parent_id: r.parentId,
    created_at: r.createdAt,
    settled_at: r.settledAt,
  };
}

export class ResonateIndex extends Actor {
  @Ephemeral private readonly orm: DurableActorsDatabase<typeof indexSchema>;

  constructor(context: ActorContext) {
    super(context);
    for (const stmt of INDEX_MIGRATION_STATEMENTS) {
      this.db.exec(stmt);
    }
    this.orm = drizzle(this.db, { schema: indexSchema });
  }

  async upsert(row: IndexRow): Promise<void> {
    await this.orm
      .insert(resonateIndex)
      .values({
        id: row.id,
        binding: row.binding,
        func: row.func,
        state: row.state,
        taskState: row.task_state,
        lastError: row.last_error,
        parentId: row.parent_id,
        createdAt: row.created_at,
        settledAt: row.settled_at,
      })
      .onConflictDoUpdate({
        target: resonateIndex.id,
        set: {
          state: sql`excluded.state`,
          taskState: sql`excluded.task_state`,
          lastError: sql`excluded.last_error`,
          settledAt: sql`excluded.settled_at`,
          func: sql`COALESCE(excluded.func, ${resonateIndex.func})`,
        },
        setWhere: isNull(resonateIndex.settledAt),
      });
  }

  async remove(id: string): Promise<void> {
    await this.orm.delete(resonateIndex).where(eq(resonateIndex.id, id));
  }

  async getBinding(id: string): Promise<string | null> {
    const [row] = await this.orm
      .select({ binding: resonateIndex.binding })
      .from(resonateIndex)
      .where(eq(resonateIndex.id, id));
    return row?.binding ?? null;
  }

  async overview(): Promise<OverviewResult> {
    const [countsRow] = await this.orm
      .select({
        total: sql<number>`COUNT(*)`,
        roots: sql<number | null>`SUM(CASE WHEN ${resonateIndex.parentId} IS NULL THEN 1 ELSE 0 END)`,
        halted: sql<number | null>`SUM(CASE WHEN ${resonateIndex.taskState} = 'halted' THEN 1 ELSE 0 END)`,
        pending: sql<number | null>`SUM(CASE WHEN ${resonateIndex.state} = 'pending' AND COALESCE(${resonateIndex.taskState}, '') <> 'halted' THEN 1 ELSE 0 END)`,
        resolved: sql<number | null>`SUM(CASE WHEN ${resonateIndex.state} = 'resolved' THEN 1 ELSE 0 END)`,
        failed: sql<number | null>`SUM(CASE WHEN ${resonateIndex.state} IN ('rejected','rejected_canceled','rejected_timedout') THEN 1 ELSE 0 END)`,
        avg_ms: sql<number | null>`CAST(AVG(CASE WHEN ${resonateIndex.settledAt} IS NOT NULL THEN ${resonateIndex.settledAt} - ${resonateIndex.createdAt} END) AS INTEGER)`,
      })
      .from(resonateIndex);

    const haltedRows = await this.orm
      .select()
      .from(resonateIndex)
      .where(eq(resonateIndex.taskState, "halted"))
      .orderBy(asc(resonateIndex.createdAt))
      .limit(25);

    const failedRows = await this.orm
      .select()
      .from(resonateIndex)
      .where(inArray(resonateIndex.state, [...FAILED_STATES]))
      .orderBy(desc(sql`COALESCE(${resonateIndex.settledAt}, ${resonateIndex.createdAt})`))
      .limit(25);

    const pendingRows = await this.orm
      .select()
      .from(resonateIndex)
      .where(and(eq(resonateIndex.state, "pending"), sql`COALESCE(${resonateIndex.taskState}, '') <> 'halted'`))
      .orderBy(asc(resonateIndex.createdAt))
      .limit(25);

    return {
      counts: countsRow ?? { total: 0, roots: 0, halted: 0, pending: 0, resolved: 0, failed: 0, avg_ms: null },
      halted: haltedRows.map(toIndexRow),
      failed: failedRows.map(toIndexRow),
      pending: pendingRows.map(toIndexRow),
    };
  }

  async runs(query: RunsQuery): Promise<RunsResult> {
    const conditions: SQL[] = [];
    if (query.state === "halted") {
      conditions.push(eq(resonateIndex.taskState, "halted"));
    } else if (query.state === "pending") {
      conditions.push(and(eq(resonateIndex.state, "pending"), sql`COALESCE(${resonateIndex.taskState}, '') <> 'halted'`)!);
    } else if (query.state === "failed") {
      conditions.push(inArray(resonateIndex.state, [...FAILED_STATES]));
    } else if (query.state) {
      conditions.push(eq(resonateIndex.state, query.state));
    }

    if (query.binding) conditions.push(eq(resonateIndex.binding, query.binding));
    if (query.func) conditions.push(eq(resonateIndex.func, query.func));
    if (query.q) {
      const pattern = `%${query.q}%`;
      conditions.push(or(like(resonateIndex.id, pattern), sql`COALESCE(${resonateIndex.func}, '') LIKE ${pattern}`)!);
    }
    if (query.roots) conditions.push(isNull(resonateIndex.parentId));

    const where = conditions.length > 0 ? and(...conditions) : undefined;
    const limit = query.limit ?? 50;
    const offset = query.offset ?? 0;

    const runRows = await this.orm
      .select()
      .from(resonateIndex)
      .where(where)
      .orderBy(desc(resonateIndex.createdAt))
      .limit(limit)
      .offset(offset);

    const [countRow] = await this.orm
      .select({ n: sql<number>`COUNT(*)` })
      .from(resonateIndex)
      .where(where);

    const funcRows = await this.orm
      .selectDistinct({ func: resonateIndex.func })
      .from(resonateIndex)
      .where(isNotNull(resonateIndex.func))
      .orderBy(asc(resonateIndex.func));

    return {
      total: countRow?.n ?? 0,
      runs: runRows.map(toIndexRow),
      funcs: funcRows.map((r) => r.func).filter((f): f is string => f !== null),
    };
  }

  async functions(): Promise<FuncStat[]> {
    const funcExpr = sql<string>`COALESCE(${resonateIndex.func}, '(promise)')`;
    const rows = await this.orm
      .select({
        binding: resonateIndex.binding,
        func: funcExpr,
        total: sql<number>`COUNT(*)`,
        pending: sql<number>`SUM(CASE WHEN ${resonateIndex.state} = 'pending' THEN 1 ELSE 0 END)`,
        resolved: sql<number>`SUM(CASE WHEN ${resonateIndex.state} = 'resolved' THEN 1 ELSE 0 END)`,
        failed: sql<number>`SUM(CASE WHEN ${resonateIndex.state} IN ('rejected','rejected_canceled','rejected_timedout') THEN 1 ELSE 0 END)`,
        avg_ms: sql<number | null>`CAST(AVG(CASE WHEN ${resonateIndex.settledAt} IS NOT NULL THEN ${resonateIndex.settledAt} - ${resonateIndex.createdAt} END) AS INTEGER)`,
        last_run_at: sql<number | null>`MAX(${resonateIndex.createdAt})`,
      })
      .from(resonateIndex)
      .groupBy(resonateIndex.binding, funcExpr);

    return rows;
  }
}
