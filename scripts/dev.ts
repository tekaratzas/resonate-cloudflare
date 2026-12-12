import { spawn } from "node:child_process";
import { once } from "node:events";

const children = [
  spawn("terse", ["actor", "dev"], { stdio: ["ignore", "inherit", "inherit"] }),
  spawn("bun", ["--watch", "src/server.ts"], { stdio: "inherit" }),
];

const stop = () => {
  for (const child of children) {
    if (child.exitCode === null) child.kill("SIGTERM");
  }
};

process.on("SIGINT", stop);
process.on("SIGTERM", stop);

const [code] = await Promise.race(children.map((child) => once(child, "exit")));
stop();
process.exit(code ?? 0);
