import { defineExtension, section } from "@earendil-works/pi-durable";
import { Effect, Schema, Stream } from "effect";
import { Hands } from "./hands/client.ts";
import { Images } from "./images.ts";
import { Call, text, tool, ToolError } from "./tool.ts";

const DEFAULT_TIMEOUT_SECONDS = 120;
const MAX_TIMEOUT_SECONDS = 1_800;
const DEFAULT_LINES = 2_000;

const pathField = Schema.String.annotate({
  description: "Absolute, or relative to the workspace",
});

const bash = tool({
  name: "bash",
  description:
    "Run a bash command in the workspace. Returns the end of its combined output. Each call is a new shell.",
  parameters: {
    command: Schema.NonEmptyString,
    timeout: Schema.optionalKey(
      Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: MAX_TIMEOUT_SECONDS })).annotate({
        description: `Seconds; ${DEFAULT_TIMEOUT_SECONDS} by default`,
      }),
    ),
  },
  outputLimits: { retain: "tail" },
  deadlineSeconds: ({ timeout = DEFAULT_TIMEOUT_SECONDS }) => timeout + 10,
  run: Effect.fnUntraced(function* ({ command, timeout = DEFAULT_TIMEOUT_SECONDS }) {
    const hands = yield* Hands;
    const { api } = yield* Call;
    let problem: string | undefined = "The command ended without an exit code.";
    yield* hands.Run({ command, timeoutSeconds: timeout }).pipe(
      Stream.runForEach((event) =>
        Effect.sync(() => {
          if (event._tag === "Output") api.output(event.text);
          else if (event._tag === "TimedOut") problem = `Stopped after ${timeout} seconds.`;
          else problem = event.code === 0 ? undefined : `Exit code ${event.code}.`;
        }),
      ),
    );
    if (!problem) return api.retainedOutput().text ? {} : "Done, with no output.";
    api.output(`\n${problem}`);
    return { isError: true };
  }),
});

const read = tool({
  name: "read",
  description:
    "Read a text file or look at an image. Documents such as PDF, Word and Excel files are not supported.",
  parameters: {
    path: pathField,
    from_line: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThan(0))),
    lines: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThan(0))),
  },
  repeatable: true,
  run: Effect.fnUntraced(function* ({ path, from_line = 1, lines = DEFAULT_LINES }) {
    const hands = yield* Hands;
    const contents = yield* hands.Read({ path, fromLine: from_line, lines });
    if (contents._tag === "Text")
      return contents.nextLine === undefined
        ? contents.text
        : `${contents.text}\n[More follows; continue with from_line ${contents.nextLine}]`;
    const { image, notes } = yield* (yield* Images).fit(contents.bytes, contents.mimeType);
    if (!image) return yield* new ToolError({ message: notes.join(" ") });
    return { output: [...(notes.length ? text(notes.join(" ")) : []), image] };
  }),
});

const write = tool({
  name: "write",
  description: "Create or replace a file. Makes missing folders.",
  parameters: { path: pathField, content: Schema.String },
  repeatable: true,
  run: Effect.fnUntraced(function* ({ path, content }) {
    yield* (yield* Hands).Write({ path, content });
    return `Wrote ${path}.`;
  }),
});

const edit = tool({
  name: "edit",
  description: "Replace one exact piece of text in a file. old_text must occur exactly once.",
  parameters: { path: pathField, old_text: Schema.NonEmptyString, new_text: Schema.String },
  run: Effect.fnUntraced(function* ({ path, old_text, new_text }) {
    yield* (yield* Hands).Edit({ path, oldText: old_text, newText: new_text });
    return `Edited ${path}.`;
  }),
});

export const workspace = Effect.gen(function* () {
  return defineExtension({
    name: "workspace",
    tools: [yield* bash, yield* read, yield* write, yield* edit],
    sections: [
      section(
        "workspace",
        () =>
          "The workspace is a Git repository holding your public site; read its AGENTS.md before you change it. Pushing to main publishes it, which takes a few minutes. The shell's network reaches little beyond GitHub, npm and the Nix caches, so read other sites with web_read. Files people attach are saved on this machine and listed under their message.",
      ),
    ],
  });
});
