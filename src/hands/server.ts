import {
  Config,
  Duration,
  Effect,
  FileSystem,
  Layer,
  Path,
  PlatformError,
  Schedule,
  Semaphore,
  Stream,
} from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { HandsError, HandsRpcs } from "./protocol.ts";

const MAX_TEXT_BYTES = 50_000;
/** In Base64 it must fit the 16 MiB that Effect allows one RPC message. */
const MAX_FILE_BYTES = 12_000_000;
const MAX_DOWNLOAD_BYTES = 100_000_000;
/** How long to keep reading output held open by processes a finished command left behind. */
const LINGER = "300 millis";

const IMAGES: Record<string, string> = {
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".gif": "image/gif",
  ".webp": "image/webp",
};

const explain = (error: PlatformError.PlatformError | { readonly message: string }) =>
  new HandsError({ message: error.message });

export const HandlersLive = HandsRpcs.toLayer(
  Effect.gen(function* () {
    const files = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const http = HttpClient.filterStatusOk(yield* HttpClient.HttpClient);
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const workspace = yield* Config.String("ELTORO_WORKSPACE");
    const attachments = yield* Config.String("ELTORO_ATTACHMENTS");
    const oneWriter = yield* Semaphore.make(1);
    const at = (given: string) => path.resolve(workspace, given);

    const writeWhole = Effect.fnUntraced(function* (target: string, content: string) {
      yield* files.makeDirectory(path.dirname(target), { recursive: true });
      yield* files.writeFileString(target, content);
    });

    const sized = Effect.fnUntraced(function* (target: string) {
      const info = yield* files.stat(target);
      if (info.type !== "File")
        return yield* new HandsError({ message: `${target} is not a regular file` });
      if (Number(info.size) > MAX_FILE_BYTES)
        return yield* new HandsError({ message: `${target} is over ${MAX_FILE_BYTES} bytes` });
    });

    const textOf = Effect.fnUntraced(function* (target: string) {
      const bytes = yield* files.readFile(target);
      return yield* Effect.try({
        try: () => new TextDecoder("utf-8", { fatal: true }).decode(bytes),
        catch: () => undefined,
      }).pipe(
        Effect.filterOrFail((text) => !text.includes("\0")),
        Effect.mapError(
          () =>
            new HandsError({
              message: `${path.basename(target)} is not text or an image, so you cannot read it. Documents such as PDF, Word and Excel files are not supported. Tell the person that, and ask for the text, a CSV or a screenshot instead.`,
            }),
        ),
      );
    });

    return HandsRpcs.of({
      Run: ({ command, timeoutSeconds }) =>
        Stream.unwrap(
          Effect.gen(function* () {
            const child = yield* spawner.spawn(
              ChildProcess.make("bash", ["-c", command], {
                cwd: workspace,
                stdin: "ignore",
                forceKillAfter: "2 seconds",
              }),
            );
            const output = child.all.pipe(
              Stream.decodeText(),
              Stream.map((text) => ({ _tag: "Output" as const, text })),
              Stream.interruptWhen(child.exitCode.pipe(Effect.andThen(Effect.sleep(LINGER)))),
            );
            const exit = child.exitCode.pipe(
              Effect.map((code) => ({ _tag: "Exited" as const, code: Number(code) })),
            );
            return output.pipe(
              Stream.concat(Stream.fromEffect(exit)),
              Stream.interruptWhen(Effect.sleep(Duration.seconds(timeoutSeconds))),
              Stream.concat(Stream.succeed({ _tag: "TimedOut" as const })),
              Stream.takeUntil((event) => event._tag === "Exited"),
            );
          }),
        ).pipe(Stream.mapError(explain)),

      Read: Effect.fn("Hands.Read")(function* ({ path: given, fromLine, lines }) {
        const target = at(given);
        yield* sized(target);
        const mimeType = IMAGES[path.extname(target).toLowerCase()];
        if (mimeType)
          return { _tag: "Image" as const, bytes: yield* files.readFile(target), mimeType };
        const all = (yield* textOf(target)).split("\n");
        const start = Math.max(0, fromLine - 1);
        const shown: string[] = [];
        let bytes = 0;
        for (const line of all.slice(start, start + lines)) {
          bytes += Buffer.byteLength(line) + 1;
          if (bytes > MAX_TEXT_BYTES && shown.length) break;
          shown.push(line.slice(0, MAX_TEXT_BYTES));
        }
        const next = start + shown.length;
        return {
          _tag: "Text" as const,
          text: shown.join("\n"),
          ...(next < all.length && { nextLine: next + 1 }),
        };
      }, Effect.mapError(explain)),

      Bytes: Effect.fn("Hands.Bytes")(function* ({ path: given }) {
        yield* sized(at(given));
        return yield* files.readFile(at(given));
      }, Effect.mapError(explain)),

      Write: ({ path: given, content }) =>
        writeWhole(at(given), content).pipe(oneWriter.withPermit, Effect.mapError(explain)),

      Edit: Effect.fn("Hands.Edit")(
        function* ({ path: given, oldText, newText }) {
          const before = yield* files.readFileString(at(given));
          const matches = oldText ? before.split(oldText).length - 1 : 0;
          if (matches !== 1)
            return yield* new HandsError({
              message: `old_text must match exactly once in ${given}; it matched ${matches} times`,
            });
          yield* writeWhole(
            at(given),
            before.replace(oldText, () => newText),
          );
        },
        oneWriter.withPermit,
        Effect.mapError(explain),
      ),

      Download: Effect.fn("Hands.Download")(function* ({ url, folder, name }) {
        const target = path.join(attachments, path.basename(folder), path.basename(name));
        yield* files.makeDirectory(path.dirname(target), { recursive: true });
        yield* http.get(url).pipe(
          HttpClientResponse.stream,
          Stream.mapAccumEffect(
            () => 0,
            (total, chunk) =>
              total + chunk.length > MAX_DOWNLOAD_BYTES
                ? new HandsError({ message: `${name} is over ${MAX_DOWNLOAD_BYTES} bytes` })
                : Effect.succeed([total + chunk.length, [chunk]] as const),
          ),
          Stream.run(files.sink(target)),
          Effect.retry({
            schedule: Schedule.exponential("300 millis"),
            times: 2,
            while: (error) => !(error instanceof HandsError),
          }),
          Effect.tapError(() => Effect.ignore(files.remove(target, { force: true }))),
        );
        return target;
      }, Effect.mapError(explain)),
    });
  }),
).pipe(Layer.orDie);
