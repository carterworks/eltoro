import { defineExtension, section } from "@earendil-works/pi-durable";
import { DiscordREST } from "dfx";
import { Effect, FileSystem, Path, Schema } from "effect";
import { Channels } from "./documents.ts";
import { Hands } from "./hands/client.ts";
import { Settings } from "./settings.ts";
import { Call, text, tool, ToolError } from "./tool.ts";

export const STAY_SILENT = "stay_silent";

export const here = Effect.gen(function* () {
  const { api, context } = yield* Call;
  const channels = yield* Effect.promise(() => api.snapshot(Channels, context));
  const found = Object.entries(channels?.byId ?? {}).find(
    ([, { conversationId }]) => conversationId === api.conversationId,
  );
  return found ? found[0] : yield* new ToolError({ message: "This session has no channel." });
});

const staySilent = tool({
  name: STAY_SILENT,
  description: "End your turn without posting anything. Only where the channel section allows it.",
  parameters: {},
  repeatable: true,
  run: () => Effect.succeed({ output: text("Nothing posted."), control: { terminate: true } }),
});

const react = Effect.gen(function* () {
  const { guildId } = yield* Settings;
  const rest = yield* DiscordREST;
  const serverEmoji = yield* rest.listGuildEmojis(guildId).pipe(Effect.cachedWithTTL("10 minutes"));
  return yield* tool({
    name: "react",
    description: "Add an emoji reaction to a message in this channel.",
    parameters: {
      message: Schema.String.check(Schema.isPattern(/^\d+$/)).annotate({
        description: "The message's ID, from its header",
      }),
      emoji: Schema.NonEmptyString.annotate({
        description: "A standard emoji such as 🐂, or the name of one of this server's own",
      }),
      done: Schema.Boolean.annotate({
        description: "True when the reaction is your whole reply: your turn ends here",
      }),
    },
    repeatable: true,
    run: Effect.fnUntraced(function* ({ message, emoji, done }) {
      const name = emoji.replace(/^<?a?:?(\w+):?\d*>?$/, "$1");
      let target = emoji;
      if (/^\w+$/.test(name)) {
        const own = (yield* serverEmoji) ?? [];
        const match = own.find((each) => each.name.toLowerCase() === name.toLowerCase());
        if (!match)
          return yield* new ToolError({
            message: `No such emoji. This server has: ${own.map((each) => each.name).join(", ") || "none"}`,
          });
        target = `${match.name}:${match.id}`;
      }
      yield* rest.addMyMessageReaction(yield* here, message, encodeURIComponent(target));
      return { output: text("Reacted."), ...(done && { control: { terminate: true } }) };
    }),
  });
});

const sendFile = tool({
  name: "send_file",
  description: "Post a file from this machine in the channel, such as an image or a PDF.",
  parameters: {
    path: Schema.NonEmptyString,
    caption: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(2000))),
  },
  repeatable: true,
  run: Effect.fnUntraced(function* ({ path, caption }) {
    const rest = yield* DiscordREST;
    const bytes = yield* (yield* Hands).Bytes({ path });
    const file = new File([new Uint8Array(bytes)], (yield* Path.Path).basename(path));
    yield* rest
      .createMessage(yield* here, {
        nonce: `f${(yield* Call).api.taskId}`,
        enforce_nonce: true,
        ...(caption && { content: caption }),
        allowed_mentions: { parse: ["users"] },
      })
      .pipe(rest.withFiles([file]));
    return "Sent.";
  }),
});

export const channel = Effect.gen(function* () {
  const { openChannels, personaPath } = yield* Settings;
  const files = yield* FileSystem.FileSystem;
  const persona = yield* files.readFileString(personaPath);
  return defineExtension({
    name: "channel",
    tools: [yield* staySilent, yield* react, yield* sendFile],
    sections: [
      section("persona", () => persona, { tag: false }),
      section("channel", async ({ conversationId, read }, context) => {
        const channels = await read.snapshot(Channels, context);
        const open = Object.entries(channels?.byId ?? {}).some(
          ([id, { conversationId: own }]) => own === conversationId && openChannels.has(id),
        );
        return `Only what you write after your last tool call is posted, each paragraph as its own message. Never narrate your steps.\n${
          open
            ? "You see every message in this channel, and most are not for you. Silence is the default: call stay_silent unless you are mentioned or named, nobody else is answering a question, or you have a real correction, answer or punchline. A reaction can be the whole reply. Never just acknowledge, agree or summarise."
            : "You were mentioned or replied to, so answer. Earlier messages that nobody addressed to you are context."
        }`;
      }),
    ],
  });
});
