import { pathToFileURL } from "node:url";
import { Elysia, t } from "elysia";
import { AppService, CallerDo, MathService, ResonateIndex } from "./actors.js";
import { createClusterApp } from "./resonate/cluster.js";

const callerParams = t.Object({
  id: t.String(),
});

const callerPostBody = t.Object({
  wfId: t.String(),
  func: t.Optional(t.String()),
  args: t.Optional(t.Array(t.Unknown())),
});

const callerGetQuery = t.Object({
  wfId: t.String(),
});

export function createServer() {
  const cluster = createClusterApp({
    bindings: [
      { name: "APP", actorName: "AppService", get: (id) => AppService.get(id) },
      { name: "MATH", actorName: "MathService", get: (id) => MathService.get(id) },
    ],
    index: ResonateIndex.get("default"),
  });

  return new Elysia()
    .post(
      "/caller/:id",
      async ({ params, body }) => {
        const result = await CallerDo.get(params.id).startAndWatch(body.wfId, body.func, body.args);
        return Response.json(result);
      },
      { params: callerParams, body: callerPostBody },
    )
    .get(
      "/caller/:id",
      async ({ params, query }) => {
        const result = await CallerDo.get(params.id).getReceived(query.wfId);
        return Response.json(result);
      },
      { params: callerParams, query: callerGetQuery },
    )
    .use(cluster);
}

function startServer(): void {
  const port = Number(process.env.PORT ?? 8787);
  const hostname = process.env.HOST ?? "127.0.0.1";
  const app = createServer().listen({ hostname, port });
  const listeningPort = app.server?.port ?? port;
  console.log(`Resonate Elysia server listening on http://${hostname}:${listeningPort}`);
}

function isMainEntry(): boolean {
  const entry = process.argv[1];
  if (entry === undefined) {
    return false;
  }
  return import.meta.url === pathToFileURL(entry).href;
}

if (isMainEntry()) {
  startServer();
}
