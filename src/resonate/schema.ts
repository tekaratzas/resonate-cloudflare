import { index, integer, primaryKey, sqliteTable, text } from "drizzle-orm/sqlite-core";

export const promiseInternal = sqliteTable("__resonate_v1_promise_internal", {
  id: text("id").primaryKey(),
  state: text("state").notNull().default("pending"),
  param: text("param"),
  value: text("value"),
  tags: text("tags").notNull().default("{}"),
  timeoutAt: integer("timeout_at").notNull(),
  createdAt: integer("created_at").notNull(),
  settledAt: integer("settled_at"),
  attempts: integer("attempts").notNull().default(0),
  nextAttemptAt: integer("next_attempt_at"),
  lastError: text("last_error"),
});

export const promiseExternal = sqliteTable("__resonate_v1_promise_external", {
  id: text("id").primaryKey(),
  state: text("state").notNull().default("pending"),
  param: text("param"),
  value: text("value"),
  tags: text("tags").notNull().default("{}"),
  timeoutAt: integer("timeout_at").notNull(),
  createdAt: integer("created_at").notNull(),
  settledAt: integer("settled_at"),
});

export const callbackInternal = sqliteTable("__resonate_v1_callback_internal", {
  awaitedId: text("awaited_id").primaryKey(),
});

export const callbackExternal = sqliteTable(
  "__resonate_v1_callback_external",
  {
    awaitedId: text("awaited_id").notNull(),
    address: text("address").notNull(),
  },
  (t) => [primaryKey({ columns: [t.awaitedId, t.address] })],
);

export const outbox = sqliteTable("__resonate_v1_outbox", {
  key: text("key").primaryKey(),
  kind: text("kind").notNull(),
  address: text("address").notNull(),
  payload: text("payload").notNull(),
  state: integer("state").notNull().default(1),
  nextAttemptAt: integer("next_attempt_at"),
  attempts: integer("attempts").notNull().default(0),
});

export const task = sqliteTable("__resonate_v1_task", {
  id: integer("id").primaryKey(),
  state: text("state").notNull(),
  retries: integer("retries").notNull().default(0),
  retryLimit: integer("retry_limit").notNull().default(5),
  retryTimeoutAt: integer("retry_timeout_at"),
  leaseTimeoutAt: integer("lease_timeout_at"),
  lastError: text("last_error"),
});

export const resonateIndex = sqliteTable(
  "__resonate_v1_index",
  {
    id: text("id").primaryKey(),
    binding: text("binding").notNull().default("RESONATE"),
    func: text("func"),
    state: text("state").notNull(),
    taskState: text("task_state"),
    lastError: text("last_error"),
    parentId: text("parent_id"),
    createdAt: integer("created_at").notNull(),
    settledAt: integer("settled_at"),
  },
  (t) => [
    index("__resonate_v1_index_created").on(t.createdAt),
    index("__resonate_v1_index_state").on(t.state, t.createdAt),
  ],
);

export const storeSchema = {
  promiseInternal,
  promiseExternal,
  callbackInternal,
  callbackExternal,
  outbox,
  task,
};

export const indexSchema = {
  resonateIndex,
};

const PROMISE_COLS = `
  id         TEXT    PRIMARY KEY,
  state      TEXT    NOT NULL DEFAULT 'pending'
             CHECK (state IN ('pending','resolved','rejected','rejected_canceled','rejected_timedout')),
  param      TEXT,
  value      TEXT,
  tags       TEXT    NOT NULL DEFAULT '{}',
  timeout_at INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  settled_at INTEGER
`;

const PROMISE_CHECKS = `
  CHECK ((state <> 'pending') = (settled_at IS NOT NULL)),
  CHECK (state <> 'pending' OR value IS NULL)
`;

export const STORE_MIGRATION_STATEMENTS: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS __resonate_v1_promise_internal (
  ${PROMISE_COLS},
  attempts        INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  next_attempt_at INTEGER,
  last_error      TEXT,
  ${PROMISE_CHECKS},
  CHECK (state = 'pending' OR next_attempt_at IS NULL)
)`,
  `CREATE INDEX IF NOT EXISTS __resonate_v1_internal_timeout
  ON __resonate_v1_promise_internal (timeout_at) WHERE state = 'pending'`,
  `CREATE INDEX IF NOT EXISTS __resonate_v1_internal_retry
  ON __resonate_v1_promise_internal (next_attempt_at) WHERE state = 'pending' AND next_attempt_at IS NOT NULL`,
  `CREATE TABLE IF NOT EXISTS __resonate_v1_promise_external (
  ${PROMISE_COLS},
  ${PROMISE_CHECKS}
)`,
  `CREATE TABLE IF NOT EXISTS __resonate_v1_callback_internal (
  awaited_id TEXT PRIMARY KEY
)`,
  `CREATE TABLE IF NOT EXISTS __resonate_v1_callback_external (
  awaited_id TEXT NOT NULL,
  address    TEXT NOT NULL,
  PRIMARY KEY (awaited_id, address)
)`,
  `CREATE TABLE IF NOT EXISTS __resonate_v1_outbox (
  key             TEXT    PRIMARY KEY,
  kind            TEXT    NOT NULL CHECK (kind IN ('create','registerCallback','execute')),
  address         TEXT    NOT NULL,
  payload         TEXT    NOT NULL,
  state           INTEGER NOT NULL DEFAULT 1 CHECK (state IN (1, 2)),
  next_attempt_at INTEGER,
  attempts        INTEGER NOT NULL DEFAULT 0,
  CHECK (state = 1 OR next_attempt_at IS NULL)
)`,
  `CREATE INDEX IF NOT EXISTS __resonate_v1_outbox_due
  ON __resonate_v1_outbox (next_attempt_at) WHERE state = 1 AND next_attempt_at IS NOT NULL`,
  `CREATE TABLE IF NOT EXISTS __resonate_v1_task (
  id               INTEGER PRIMARY KEY CHECK (id = 1),
  state            TEXT    NOT NULL CHECK (state IN ('pending','acquired','suspended','halted','fulfilled')),
  retries          INTEGER NOT NULL DEFAULT 0 CHECK (retries >= 0),
  retry_limit      INTEGER NOT NULL DEFAULT 5 CHECK (retry_limit > 0),
  retry_timeout_at INTEGER,
  lease_timeout_at INTEGER,
  last_error       TEXT,
  CHECK (state = 'acquired' OR lease_timeout_at IS NULL),
  CHECK (state <> 'acquired' OR lease_timeout_at IS NOT NULL),
  CHECK (retry_timeout_at IS NULL OR state = 'pending'),
  CHECK (state NOT IN ('suspended','fulfilled') OR retries = 0),
  CHECK (state NOT IN ('pending','acquired') OR retries < retry_limit)
)`,
];

export const INDEX_MIGRATION_STATEMENTS: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS __resonate_v1_index (
    id         TEXT    PRIMARY KEY,
    binding    TEXT    NOT NULL DEFAULT 'RESONATE',
    func       TEXT,
    state      TEXT    NOT NULL,
    task_state TEXT,
    last_error TEXT,
    parent_id  TEXT,
    created_at INTEGER NOT NULL,
    settled_at INTEGER
  )`,
  `CREATE INDEX IF NOT EXISTS __resonate_v1_index_created ON __resonate_v1_index (created_at DESC)`,
  `CREATE INDEX IF NOT EXISTS __resonate_v1_index_state ON __resonate_v1_index (state, created_at DESC)`,
];
