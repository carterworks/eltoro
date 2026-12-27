import { DiscordAPIError, REST, Routes } from "discord.js";
import { Context, Effect, Layer, Redacted, Schema } from "effect";
import { split } from "./message.ts";
import { Settings } from "./settings.ts";

export class SendError extends Schema.TaggedError<SendError>()("SendError", {
  cause: Schema.Defect(),
  permanent: Schema.Boolean,
}) {}

const refused = (cause: unknown) =>
  cause instanceof DiscordAPIError && cause.status >= 400 && cause.status < 500;

export class Outbound extends Context.Service<
  Outbound,
  {
    reply(channelId: string, messageId: string, text: string): Effect.Effect<void, SendError>;
    typing(channelId: string): Effect.Effect<void>;
  }
>()("eltoro/Outbound") {
  static readonly layer = Layer.effect(
    Outbound,
    Effect.gen(function* () {
      const settings = yield* Settings;
      const rest = new REST({ api: settings.discordApi }).setToken(
        Redacted.value(settings.discordToken),
      );
      const call = (request: () => Promise<unknown>) =>
        Effect.tryPromise({
          try: request,
          catch: (cause) => new SendError({ cause, permanent: refused(cause) }),
        });
      return {
        reply: Effect.fn("Outbound.reply")(function* (channelId, messageId, text) {
          for (const [part, content] of split(text).entries()) {
            yield* call(() =>
              rest.post(Routes.channelMessages(channelId), {
                body: {
                  content,
                  // Discord drops a repeated nonce, so a reply retried after a crash posts once.
                  nonce: `${messageId}-${part}`,
                  enforce_nonce: true,
                  allowed_mentions: { parse: ["users"], replied_user: true },
                  ...(part === 0 && {
                    message_reference: { message_id: messageId, fail_if_not_exists: false },
                  }),
                },
              }),
            );
          }
        }),
        typing: (channelId) =>
          call(() => rest.post(Routes.channelTyping(channelId))).pipe(Effect.ignore),
      };
    }),
  );
}
