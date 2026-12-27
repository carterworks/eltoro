import { NodeServices } from "@effect/platform-node";
import { Effect, FileSystem, Scope, Stream } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { fakeDiscord, fakeModel, type Script, until } from "./fakes.ts";

/** Fake Discord, fake model, and the real bot running against them as a child process. */
export const makeWorld = Effect.gen(function* () {
  const files = yield* FileSystem.FileSystem;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const outer = yield* Effect.scope;
  const directory = yield* files.makeTempDirectoryScoped({ prefix: "eltoro-" });
  let script: Script = ({ last }) => `heard: ${last.split("\n").at(-1)}`;
  let output = "";
  // Its own scope, so the servers outlive the bot: they wait for open sockets when they close.
  const servers = yield* Scope.fork(outer);
  const discord = yield* fakeDiscord.pipe(Scope.provide(servers));
  const model = yield* fakeModel(() => script).pipe(Scope.provide(servers));
  let starts = 0;

  const hands = `${directory}/hands.sock`;
  yield* files.makeDirectory(`${directory}/workspace`);
  const startHands = spawner
    .spawn(
      ChildProcess.make(process.execPath, ["src/hands/main.ts"], {
        killSignal: "SIGKILL",
        extendEnv: true,
        env: {
          ELTORO_HANDS: hands,
          ELTORO_WORKSPACE: `${directory}/workspace`,
          ELTORO_ATTACHMENTS: `${directory}/attachments`,
        },
        stdout: "inherit",
        stderr: "inherit",
      }),
    )
    .pipe(Scope.provide(servers));
  let handsChild = yield* startHands;

  const start = Effect.gen(function* () {
    const scope = yield* Scope.fork(outer);
    const child = yield* spawner
      .spawn(
        ChildProcess.make(
          process.execPath,
          ["test/run-bot.ts", discord.url, model.url, `${directory}/eltoro.sqlite`, hands],
          { killSignal: "SIGKILL" },
        ),
      )
      .pipe(Scope.provide(scope));
    yield* child.all.pipe(
      Stream.decodeText(),
      Stream.runForEach((chunk) => Effect.sync(() => void (output += chunk))),
      Effect.ignore,
      Effect.forkIn(scope),
    );
    yield* discord.connected(++starts);
    return child;
  });
  let child = yield* start;

  return {
    discord,
    files,
    directory,
    options: { discord: discord.url, model: model.url, state: `${directory}/eltoro.sqlite`, hands },
    model,
    script: (next: Script) => Effect.sync(() => void (script = next)),
    output: () => output,
    replies: (count: number) =>
      until(
        () => discord.sent.length >= count && discord.sent,
        () => `${count} replies; the bot logged ${output}`,
      ),
    requests: (count: number) =>
      until(
        () => model.requests.length >= count && model.requests,
        () => `${count} model requests; the bot logged ${output}`,
      ),
    exited: Effect.suspend(() => child.exitCode),
    restartHands: Effect.fnUntraced(function* (whileDown: Effect.Effect<void> = Effect.void) {
      yield* handsChild.kill({ killSignal: "SIGKILL" });
      yield* whileDown;
      handsChild = yield* startHands;
    }),
    restart: Effect.fnUntraced(function* (
      signal: "SIGKILL" | "SIGTERM",
      whileDown: Effect.Effect<void> = Effect.void,
    ) {
      yield* child.kill({ killSignal: signal });
      yield* whileDown;
      child = yield* start;
    }),
  };
}).pipe(Effect.provide(NodeServices.layer));

export const quiet = Effect.sleep("250 millis");
