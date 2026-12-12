import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { startLocalActors } from "terse-sdk/dev";

const dataDir = await mkdtemp(join(tmpdir(), "resonate-terse-e2e-"));
const runtime = await startLocalActors({
  entrypoint: "src/actors.ts",
  dataDir,
  port: 0,
  quiet: true,
});

const { controlPlaneUrl, projectId, apiKey } = runtime.connection;
const actorUrl = `${controlPlaneUrl}/v1/projects/${projectId}/actors`;

const server = spawn("bun", ["src/server.ts"], {
  env: {
    ...process.env,
    PORT: "0",
    HOST: "127.0.0.1",
    TERSE_ACTOR_URL: actorUrl,
    DURABLE_ACTORS_CONTROL_PLANE_URL: controlPlaneUrl,
    DURABLE_ACTORS_PROJECT_ID: projectId,
    ...(apiKey ? { TERSE_API_KEY: apiKey, DURABLE_ACTORS_API_KEY: apiKey } : {}),
  },
  stdio: ["ignore", "pipe", "pipe"],
});

const serverExited = once(server, "exit");
let log = "";
server.stderr.on("data", (chunk) => {
  log += chunk;
});

try {
  const base = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`Elysia startup timed out\n${log}`)), 30_000);
    const finish = (err, url) => {
      clearTimeout(timer);
      if (err) reject(err);
      else resolve(url);
    };
    server.on("error", (err) => finish(err));
    server.on("exit", (code) => finish(new Error(`Elysia exited (${code})\n${log}`)));
    server.stdout.on("data", (chunk) => {
      log += chunk;
      const match = log.match(/listening on (http:\/\/127\.0\.0\.1:\d+)/);
      if (match) finish(null, match[1]);
    });
  });

  const test = spawn("bun", ["src/resonate/test/e2e.mjs"], {
    stdio: "inherit",
    env: { ...process.env, E2E_BASE_URL: base },
  });
  const [code] = await once(test, "exit");
  process.exitCode = code ?? 1;
  if (process.exitCode) console.error(log);
} finally {
  if (server.exitCode === null) server.kill("SIGTERM");
  await serverExited;
  await runtime.stop();
  await rm(dataDir, { recursive: true, force: true });
}
