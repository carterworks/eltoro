import { createHash } from "node:crypto";
import { NodeHttpClient } from "@effect/platform-node";
import {
  type Discord as Api,
  DiscordConfig,
  DiscordREST,
  DiscordRESTMemoryLive,
  Intents,
} from "dfx";
import { DiscordLive, DispatchHook } from "dfx/gateway";
import { Context, Effect, Layer, Queue, Schedule } from "effect";
import { split } from "./message.ts";
import { Settings } from "./settings.ts";

const NONCE_LIMIT = 25;

/** Dispatches in arrival order, held from the first one so none is missed while the bot starts. */
export class Inbox extends Context.Service<Inbox, Queue.Queue<Api.GatewayDispatchPayload>>()(
  "eltoro/discord/Inbox",
) {
  static readonly layer = Layer.effect(Inbox, Queue.unbounded<Api.GatewayDispatchPayload>());
}

const HookLive = Layer.effect(
  DispatchHook,
  Effect.map(
    Inbox,
    (inbox) => (payload: Api.GatewayDispatchPayload) => Effect.asVoid(Queue.offer(inbox, payload)),
  ),
);

const ConfigLive = Layer.effect(
  DiscordConfig.DiscordConfig,
  Effect.map(Settings, ({ discordToken, discordApi }) =>
    DiscordConfig.make({
      token: discordToken,
      rest: { baseUrl: discordApi },
      gateway: {
        intents: Intents.fromList(["Guilds", "GuildMessages", "MessageContent", "DirectMessages"]),
      },
    }),
  ),
);

export const DiscordLayer = DiscordLive.pipe(
  Layer.provide(HookLive),
  Layer.provideMerge(Inbox.layer),
  Layer.provide([ConfigLive, NodeHttpClient.layerUndici]),
);

/** Discord's API without the gateway, so nothing appears online. */
export const DiscordApiLayer = DiscordRESTMemoryLive.pipe(
  Layer.provide([ConfigLive, NodeHttpClient.layerUndici]),
);

export const refused = (error: object) =>
  "response" in error &&
  typeof error.response === "object" &&
  error.response !== null &&
  "status" in error.response &&
  Number(error.response.status) >= 400 &&
  Number(error.response.status) < 500;

export const untilDiscordRecovers = Schedule.min([
  Schedule.exponential("500 millis"),
  Schedule.spaced("30 seconds"),
]);

export class Outbound extends Context.Service<
  Outbound,
  {
    /**
     * Keeps trying while Discord is down; a reply Discord refuses is logged and dropped.
     * Gives the IDs of its messages.
     */
    reply(reply: {
      readonly channelId: string;
      /** Identifies the reply, so Discord drops it when a retry after a crash sends it again. */
      readonly key: string;
      readonly replyTo: string | undefined;
      readonly text: string;
      readonly onPosted: (id: string) => void;
    }): Effect.Effect<void>;
    retract(channelId: string, messageIds: readonly string[]): Effect.Effect<void>;
    typing(channelId: string): Effect.Effect<void>;
  }
>()("eltoro/discord/Outbound") {
  static readonly layer = Layer.effect(
    Outbound,
    Effect.gen(function* () {
      const rest = yield* DiscordREST;
      return {
        reply: Effect.fn("Outbound.reply")(
          function* ({ channelId, key, replyTo, text, onPosted }) {
            yield* Effect.forEach(split(text), (content, part) =>
              rest
                .createMessage(channelId, {
                  content,
                  nonce: createHash("sha256")
                    .update(`${key}-${part} ${content}`)
                    .digest("hex")
                    .slice(0, NONCE_LIMIT),
                  enforce_nonce: true,
                  allowed_mentions: { parse: ["users"], replied_user: true },
                  ...(replyTo !== undefined &&
                    part === 0 && {
                      message_reference: { message_id: replyTo, fail_if_not_exists: false },
                    }),
                })
                .pipe(
                  Effect.timeout("10 seconds"),
                  Effect.tap(({ id }) => Effect.sync(() => onPosted(id))),
                  Effect.uninterruptible,
                  Effect.tapError((error) => Effect.logWarning("reply not posted", error.message)),
                  Effect.retry({
                    schedule: untilDiscordRecovers,
                    while: (error) => !refused(error),
                  }),
                ),
            );
          },
          Effect.catch((error) => Effect.logError("Discord refused a reply", error.message)),
        ),
        retract: (channelId, messageIds) =>
          Effect.forEach(messageIds, (id) => rest.deleteMessage(channelId, id), {
            discard: true,
          }).pipe(Effect.catch((error) => Effect.logWarning("post not deleted", error.message))),
        typing: (channelId) => rest.triggerTypingIndicator(channelId).pipe(Effect.ignore),
      };
    }),
  );
}
