import { createServer } from "node:http";
import { createModels, createProvider } from "@earendil-works/pi-ai";
import { openAICompletionsApi } from "@earendil-works/pi-ai/api/openai-completions.lazy";
import { NodeHttpServer, NodeSocket } from "@effect/platform-node";
import { ConfigProvider, Duration, Effect, Layer, Schedule, type Scope, Stream } from "effect";
import {
  type HttpMethod,
  HttpRouter,
  HttpServer,
  HttpServerRequest,
  HttpServerResponse,
} from "effect/http";
import { Socket } from "effect/socket";
import { Bot } from "../src/app.ts";
import { DiscordApiLayer } from "../src/discord.ts";
import { Model } from "../src/model.ts";
import { Settings } from "../src/settings.ts";

const SENT_AT = "2026-12-27T22:00:00.000Z";
const DISCORD_EPOCH = 1_420_070_400_000n;

export const GUILD = "100";
export const BOT = "999";
export const ids = { general: "201", hangout: "202", thread: "203", dm: "204", archived: "205" };

export const user = (id: string, name: string, bot = false) => ({
  id,
  username: name.toLowerCase(),
  global_name: name,
  bot,
});
const toro = user(BOT, "toro", true);
export const amy = user("301", "Amy");
export const bob = user("302", "Bob");
export const mallory = user("666", "Mallory");

/** Waits for `probe` to become truthy, and dies with `what` when it does not. */
export const until = <A>(probe: () => A | undefined | false, what: () => string) =>
  Effect.suspend(() => {
    const value = probe();
    return value ? Effect.succeed(value) : Effect.fail("not yet" as const);
  }).pipe(
    Effect.retry(Schedule.spaced("10 millis")),
    Effect.timeoutOrElse({
      duration: "8 seconds",
      orElse: () => Effect.die(new Error(`Timed out waiting for ${what()}`)),
    }),
  );

type Handler = Effect.Effect<
  HttpServerResponse.HttpServerResponse,
  unknown,
  HttpServerRequest.HttpServerRequest | HttpRouter.RouteContext | Scope.Scope
>;

const serve = (routes: Record<`${HttpMethod.HttpMethod} /${string}`, Handler>) =>
  Effect.gen(function* () {
    const server = yield* NodeHttpServer.make(() => createServer(), {
      port: 0,
      host: "127.0.0.1",
    });
    const app = HttpRouter.addAll(
      Object.entries(routes).map(([route, handler]) => {
        const [method, path] = route.split(" ") as [HttpMethod.HttpMethod, `/${string}`];
        return HttpRouter.route(method, path, handler);
      }),
    );
    yield* Layer.build(
      HttpRouter.serve(app, { disableLogger: true, disableListenLog: true }).pipe(
        Layer.provide(Layer.succeed(HttpServer.HttpServer, server)),
        Layer.provide(NodeHttpServer.layerHttpServices),
      ),
    );
    if (server.address._tag !== "InetAddressV4")
      return yield* Effect.die("expected an IPv4 address");
    return `127.0.0.1:${server.address.port}`;
  });

const json = (body: unknown, status = 200) => HttpServerResponse.jsonUnsafe(body, { status });
const empty = HttpServerResponse.empty({ status: 204 });
const requestJson = Effect.flatMap(
  HttpServerRequest.HttpServerRequest,
  (request) => request.json,
) as Effect.Effect<any, unknown, HttpServerRequest.HttpServerRequest>;
const messageBody = Effect.gen(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (!request.headers["content-type"]?.startsWith("multipart/"))
    return { input: yield* requestJson, file: undefined };
  const web = yield* HttpServerRequest.toWeb(request);
  const form = yield* Effect.promise(() => web.formData());
  const file = [...form.values()].find((value) => value instanceof File)!;
  return {
    input: JSON.parse(String(form.get("payload_json"))),
    file: { name: file.name, text: yield* Effect.promise(() => file.text()) },
  };
});
const param = (name: string) => Effect.map(HttpRouter.params, (params) => params[name]!);

type Sent = {
  channelId: string;
  content: string;
  nonce: string;
  replyTo?: string;
  file?: { name: string; text: string };
};

export const fakeDiscord = Effect.gen(function* () {
  const sent: Sent[] = [];
  const outcomes: string[] = [];
  const reactions: string[] = [];
  const typing: string[] = [];
  const deleted: string[] = [];
  const removed = new Set<string>();
  let sendDelay = 0;
  const uploads = new Map<string, Uint8Array>();
  const messages = new Map<string, any>();
  let write: Socket.Writer["write"] | undefined;
  let sequence = 0;
  let lastId = 0n;
  const newId = () => {
    const now = (BigInt(Date.now()) - DISCORD_EPOCH) << 22n;
    return String((lastId = now > lastId ? now : lastId + 1n));
  };
  let stalled = false;
  let failSends = 0;
  let unreadable: string | undefined;
  let ready = 0;

  const raw = (channelId: string, author: any, content: string, extra: object = {}) => ({
    id: newId(),
    channel_id: channelId,
    guild_id: GUILD,
    author,
    member: { nick: null },
    content,
    timestamp: SENT_AT,
    mentions: [...content.matchAll(/<@(\d+)>/g)].map(([, id]) => ({
      ...[toro, amy, bob].find((known) => known.id === id)!,
      member: { nick: null },
    })),
    attachments: [],
    type: 0,
    ...extra,
  });
  const dispatch = (t: string, d: unknown) =>
    Effect.suspend(() => write!(JSON.stringify({ op: 0, t, s: ++sequence, d }))).pipe(Effect.orDie);

  const sendReady = Effect.suspend(() =>
    dispatch("READY", {
      v: 10,
      user: toro,
      guilds: [],
      session_id: "s",
      resume_gateway_url: `ws://${address}`,
      application: { id: BOT, flags: 0 },
    }),
  );

  const gateway = Effect.gen(function* () {
    const socket = yield* (yield* HttpServerRequest.HttpServerRequest).upgrade;
    const reader = yield* socket.reader;
    const writer = yield* socket.writer;
    write = writer.write;
    yield* writer.write(JSON.stringify({ op: 10, d: { heartbeat_interval: 40_000 } }));
    yield* reader.pull.pipe(
      Effect.flatMap(
        Effect.forEach((frame) => {
          const { op } = JSON.parse(
            typeof frame === "string" ? frame : new TextDecoder().decode(frame),
          );
          if (op === 1) return writer.write(JSON.stringify({ op: 11 }));
          if (op !== 2) return Effect.void;
          ready++;
          return sendReady;
        }),
      ),
      Effect.forever,
      Effect.ignore,
    );
    return HttpServerResponse.empty();
  });

  const channelAt = (id: string) => ({
    id,
    type: id === ids.thread || id === ids.archived ? 11 : id === ids.dm ? 1 : 0,
    last_message_id: [...messages.values()].findLast((m) => m.channel_id === id)?.id,
    ...((id === ids.thread || id === ids.archived) && {
      parent_id: ids.general,
      thread_metadata: {},
    }),
  });

  const address: string = yield* serve({
    "GET /": gateway,
    "GET /gateway/bot": Effect.suspend(() =>
      Effect.succeed(
        json({
          url: `ws://${address}`,
          shards: 1,
          session_start_limit: { total: 9, remaining: 9, reset_after: 0, max_concurrency: 1 },
        }),
      ),
    ),
    "GET /users/@me": Effect.succeed(json(toro)),
    "GET /applications/@me": Effect.succeed(json({ id: BOT })),
    "PUT /applications/:id/commands": Effect.succeed(json([])),
    "GET /guilds/:guild/members/:id": Effect.map(param("id"), (id) => {
      const member = [amy, bob].find((known) => known.id === id);
      return member
        ? json({ user: member })
        : json({ message: "Unknown Member", code: 10007 }, 404);
    }),
    "GET /users/:id": Effect.succeed(json({ message: "Unknown User", code: 10013 }, 404)),
    "GET /channels/:id": Effect.map(param("id"), (id) =>
      id === unreadable
        ? json({ message: "down", code: 0 }, 500)
        : json({ ...channelAt(id), ...(id !== ids.dm && { guild_id: GUILD }) }),
    ),
    "GET /channels/:id/threads/archived/public": Effect.map(param("id"), (id) =>
      json({
        threads: id === ids.general ? [{ ...channelAt(ids.archived), guild_id: GUILD }] : [],
        members: [],
        has_more: false,
      }),
    ),
    "DELETE /channels/:id/messages/:message": Effect.map(param("message"), (id) => {
      deleted.push(messages.get(id).content);
      removed.add(id);
      return empty;
    }),
    "POST /channels/:id/typing": Effect.map(param("id"), (id) => {
      typing.push(id);
      return empty;
    }),
    "GET /channels/:id/messages/:message": Effect.map(param("message"), (id) =>
      messages.has(id) ? json(messages.get(id)) : json({ message: "Unknown", code: 10008 }, 404),
    ),
    "GET /guilds/:guild/channels": Effect.sync(() =>
      json([ids.general, ids.hangout].map((id) => ({ ...channelAt(id), guild_id: GUILD }))),
    ),
    "GET /guilds/:guild/threads/active": Effect.sync(() =>
      json({ threads: [{ ...channelAt(ids.thread), guild_id: GUILD }], members: [] }),
    ),
    "GET /channels/:id/messages": Effect.gen(function* () {
      const id = yield* param("id");
      if (id === unreadable) return json({ message: "down", code: 0 }, 500);
      const { url } = yield* HttpServerRequest.HttpServerRequest;
      const after = BigInt(new URL(url, "http://fake").searchParams.get("after") ?? 0);
      const later = [...messages.values()].filter(
        (message) => message.channel_id === id && BigInt(message.id) > after,
      );
      // Unlike the gateway, the API leaves out where a message is and its author's nickname.
      const listed = later.slice(0, 100).map(({ guild_id: _, member: __, ...message }) => message);
      return json(listed.reverse());
    }),
    "GET /guilds/:guild/emojis": Effect.succeed(json([{ id: "55", name: "Bull" }])),
    "PUT /channels/:id/messages/:message/reactions/:emoji/@me": Effect.map(
      HttpRouter.params,
      ({ id, message, emoji }) => {
        reactions.push(`${id} ${message} ${emoji}`);
        return empty;
      },
    ),
    "GET /cdn/:name": Effect.flatMap(param("name"), (name) =>
      stalled ? Effect.never : Effect.succeed(HttpServerResponse.uint8Array(uploads.get(name)!)),
    ),
    "POST /search": Effect.map(requestJson, ({ query }) =>
      json({ results: [{ url: "https://a.example", title: "A", highlights: [`about ${query}`] }] }),
    ),
    "POST /contents": Effect.map(requestJson, ({ urls }) =>
      json({ results: [{ url: urls[0], title: null, text: "page text" }] }),
    ),
    "POST /channels/:id/messages": Effect.gen(function* () {
      const { input, file } = yield* messageBody;
      yield* Effect.sleep(sendDelay);
      if (failSends > 0) {
        failSends--;
        return json({ message: "down", code: 0 }, 500);
      }
      const channelId = yield* param("id");
      const repeated =
        input.enforce_nonce && [...messages.values()].find((m) => m.nonce === input.nonce);
      if (repeated) return json(repeated);
      const replyTo = input.message_reference?.message_id;
      sent.push({
        channelId,
        content: input.content,
        nonce: input.nonce,
        replyTo,
        ...(file && { file }),
      });
      const message = raw(channelId, toro, input.content, { nonce: input.nonce });
      messages.set(message.id, message);
      return json(message);
    }),
    "POST /interactions/:id/:token/callback": Effect.map(requestJson, (input) => {
      outcomes.push(input.data.content);
      return empty;
    }),
  });

  return {
    url: `http://${address}`,
    sent,
    outcomes,
    reactions,
    typing,
    deleted,
    messages,
    upload: (name: string, contentType: string, bytes: Uint8Array) => {
      uploads.set(name, bytes);
      return { filename: name, url: `http://${address}/cdn/${name}`, content_type: contentType };
    },
    raw,
    /** Posted while the bot was not looking. */
    past: (channelId: string, author: any, content: string) => {
      const message = raw(channelId, author, content);
      messages.set(message.id, message);
      return message.id;
    },
    say: Effect.fnUntraced(function* (
      channelId: string,
      author: any,
      content: string,
      extra: object = {},
    ) {
      const message = raw(channelId, author, content, extra);
      messages.set(message.id, message);
      yield* dispatch("MESSAGE_CREATE", message);
      return message.id;
    }),
    command: (name: string, channelId: string) =>
      dispatch("INTERACTION_CREATE", {
        id: newId(),
        application_id: BOT,
        type: 2,
        token: "t",
        guild_id: GUILD,
        channel: { id: channelId, type: 0 },
        member: { user: amy, roles: [] },
        data: { id: "1", name, type: 1 },
      }),
    stallDownloads: (stall: boolean) => Effect.sync(() => void (stalled = stall)),
    failHistory: (channelId?: string) => Effect.sync(() => void (unreadable = channelId)),
    sendReady,
    /** The bot's messages that a reader still sees. */
    visible: () =>
      [...messages.values()]
        .filter(({ id, author }) => author.id === BOT && !removed.has(id))
        .map(({ content }) => content),
    slowSends: (millis: number) => Effect.sync(() => void (sendDelay = millis)),
    failNextSends: (count: number) => Effect.sync(() => void (failSends = count)),
    connected: (times: number) =>
      until(
        () => ready >= times,
        () => "the gateway",
      ),
    lastBotMessage: () => [...messages.values()].findLast((m) => m.author.id === BOT),
  };
});

type Turn =
  | string
  | Stream.Stream<string>
  | { status: number }
  | { tool: string; args: object; saying?: Stream.Stream<string> };
export type Request = {
  last: string;
  role: string;
  system: string;
  users: string[];
  assistants: string[];
  images: number;
  body: { messages: unknown[]; tools: unknown[] };
};
export type Script = (request: Request) => Turn | Effect.Effect<Turn>;

const contentOf = (value: any): string =>
  typeof value === "string" ? value : (value ?? []).map((part: any) => part.text ?? "").join("");

export const fakeModel = (script: () => Script) =>
  Effect.gen(function* () {
    const requests: Request[] = [];
    const address = yield* serve({
      "POST /v1/chat/completions": Effect.gen(function* () {
        const body = yield* requestJson;
        const { messages } = body;
        const from = (role: string): string[] =>
          messages.filter((m: any) => m.role === role).map((m: any) => contentOf(m.content));
        const request = {
          last: contentOf(messages.at(-1).content),
          role: messages.at(-1).role as string,
          system: from("system").join("\n"),
          users: from("user"),
          assistants: from("assistant"),
          images: messages
            .flatMap((m: any) => (Array.isArray(m.content) ? m.content : []))
            .filter((part: any) => part.type === "image_url").length,
          body,
        };
        requests.push(request);
        const chunk = (choice: object) =>
          `data: ${JSON.stringify({ id: "x", object: "chat.completion.chunk", created: 1, model: "m", choices: [{ index: 0, ...choice }] })}\n\n`;
        const scripted = script()(request);
        const turn = Effect.isEffect(scripted) ? yield* scripted : scripted;
        if (typeof turn === "object" && "status" in turn) return json({}, turn.status);
        const words = Stream.isStream(turn)
          ? turn
          : typeof turn === "string"
            ? Stream.make(turn)
            : (turn.saying ?? Stream.empty);
        const call =
          typeof turn === "object" && "tool" in turn
            ? [
                {
                  index: 0,
                  id: `c${requests.length}`,
                  type: "function",
                  function: { name: turn.tool, arguments: JSON.stringify(turn.args) },
                },
              ]
            : undefined;
        return HttpServerResponse.stream(
          words.pipe(
            Stream.map((content) => chunk({ delta: { role: "assistant", content } })),
            Stream.concat(
              Stream.make(
                chunk({ delta: { role: "assistant", ...(call && { tool_calls: call }) } }),
                chunk({ delta: {}, finish_reason: call ? "tool_calls" : "stop" }),
                "data: [DONE]\n\n",
              ),
            ),
            Stream.encodeText,
          ),
          { contentType: "text/event-stream" },
        );
      }),
    });
    return { requests, url: `http://${address}/v1` };
  });

const model = (baseUrl: string) => {
  const models = createModels();
  models.setProvider(
    createProvider({
      id: "fake",
      name: "fake",
      baseUrl,
      auth: { apiKey: { name: "fake", resolve: async () => ({ auth: { apiKey: "x" } }) } },
      models: [
        {
          id: "m",
          name: "m",
          api: "openai-completions",
          provider: "fake",
          baseUrl,
          reasoning: false,
          input: ["text", "image"],
          cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
          contextWindow: 1_000_000,
          maxTokens: 4096,
        },
      ],
      api: openAICompletionsApi(),
    }),
  );
  return Layer.succeed(Model, {
    models,
    ref: { provider: "fake", modelId: "m" },
    contextWindow: 1_000_000,
    cacheLifetime: Duration.seconds(4),
  });
};

/** dfx always dials gateway.discord.gg, whatever address the API gives it. */
const gatewayAt = (discord: string) =>
  Layer.effect(
    Socket.WebSocketConstructor,
    Effect.gen(function* () {
      const open = yield* Socket.WebSocketConstructor;
      return (_: string, options?: Socket.WebSocketConstructorOptions) =>
        open(discord.replace("http", "ws"), options);
    }),
  ).pipe(Layer.provide(NodeSocket.layerWebSocketConstructor));

type BotOptions = { discord: string; model: string; state: string; hands: string };

const config = (options: BotOptions) =>
  ConfigProvider.layer(
    ConfigProvider.fromUnknown({
      DISCORD_TOKEN: "token",
      DISCORD_API: options.discord,
      DISCORD_GUILD_ID: GUILD,
      ELTORO_OPEN_CHANNELS: ids.hangout,
      ELTORO_STATE: options.state,
      ELTORO_HANDS: options.hands,
      EXA_API_KEY: "key",
      EXA_API: options.discord,
    }),
  );

export const bot = (options: BotOptions) =>
  Bot.pipe(
    Layer.provide([model(options.model), gatewayAt(options.discord)]),
    Layer.provide(config(options)),
  );

/** What the import needs, pointed at the fakes. */
export const importer = (options: BotOptions) =>
  Layer.mergeAll(DiscordApiLayer, model(options.model)).pipe(
    Layer.provideMerge(Settings.layer),
    Layer.provide(config(options)),
  );
