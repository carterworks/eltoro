import { createServer, type IncomingMessage } from "node:http";
import type { AddressInfo } from "node:net";
import { createModels, createProvider } from "@earendil-works/pi-ai";
import { openAICompletionsApi } from "@earendil-works/pi-ai/api/openai-completions.lazy";
import { ConfigProvider, Layer } from "effect";
import { WebSocketServer, type WebSocket } from "ws";
import * as Gateway from "../src/gateway.ts";
import { Model } from "../src/model.ts";
import { Outbound } from "../src/outbound.ts";
import { Sessions } from "../src/sessions.ts";
import { Settings } from "../src/settings.ts";

const SENT_AT = "2026-12-27T22:00:00.000Z";
const DISCORD_EPOCH = 1_420_070_400_000n;

export const GUILD = "100";
export const BOT = "999";
export const ids = { general: "201", hangout: "202", thread: "203", dm: "204" };

const body = async (request: IncomingMessage) => {
  let raw = "";
  for await (const chunk of request) raw += chunk;
  return raw ? JSON.parse(raw) : {};
};

export const until = async <A>(
  probe: () => A | undefined | false,
  what: string | (() => string),
): Promise<A> => {
  for (let waited = 0; waited < 5000; waited += 10) {
    const value = probe();
    if (value) return value;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`Timed out waiting for ${typeof what === "string" ? what : what()}`);
};

export const user = (id: string, name: string, bot = false) => ({
  id,
  username: name.toLowerCase(),
  global_name: name,
  discriminator: "0",
  avatar: null,
  bot,
});
const toro = user(BOT, "toro", true);
export const amy = user("301", "Amy");
export const bob = user("302", "Bob");
const outsider = user("666", "Mallory");

type Sent = { channelId: string; content: string; nonce: string; replyTo?: string };

export const fakeDiscord = async () => {
  const sent: Sent[] = [];
  const outcomes: string[] = [];
  const messages = new Map<string, any>();
  let socket: WebSocket | undefined;
  let sequence = 0;
  let nextId = (BigInt(Date.parse(SENT_AT)) - DISCORD_EPOCH) << 22n;
  let failSends = 0;
  const channel = (id: string, type: number, extra = {}) => ({
    id,
    type,
    name: `c${id}`,
    guild_id: GUILD,
    permission_overwrites: [],
    ...extra,
  });
  const thread = channel(ids.thread, 11, {
    parent_id: ids.general,
    owner_id: amy.id,
    thread_metadata: { archived: false, auto_archive_duration: 60, locked: false },
  });

  const http = createServer(async (request, response) => {
    const path = request.url!.replace(/^\/v\d+/, "").replace(/\?.*/, "");
    const json = (value: unknown, status = 200) => {
      response.writeHead(status, { "content-type": "application/json" });
      response.end(JSON.stringify(value));
    };
    const input = await body(request);
    if (path === "/gateway/bot")
      return json({
        url: `ws://127.0.0.1:${port}`,
        shards: 1,
        session_start_limit: { total: 9, remaining: 9, reset_after: 0, max_concurrency: 1 },
      });
    if (path.endsWith("/typing")) return response.writeHead(204).end();
    const post = path.match(/^\/channels\/(\d+)\/messages$/);
    if (post && request.method === "POST") {
      if (failSends > 0) {
        failSends--;
        return json({ message: "down" }, 500);
      }
      const replyTo = input.message_reference?.message_id;
      sent.push({ channelId: post[1]!, content: input.content, nonce: input.nonce, replyTo });
      const id = String(++nextId);
      messages.set(id, raw(post[1]!, toro, input.content, { id }));
      return json(messages.get(id));
    }
    const one = path.match(/^\/channels\/\d+\/messages\/(\d+)$/);
    if (one)
      return messages.has(one[1]!) ? json(messages.get(one[1]!)) : json({ message: "?" }, 404);
    const member = path.match(/^\/guilds\/\d+\/members\/(\d+)$/);
    if (member)
      return [amy, bob].some((u) => u.id === member[1])
        ? json({ user: [amy, bob].find((u) => u.id === member[1]), roles: [], joined_at: null })
        : json({ message: "Unknown Member", code: 10007 }, 404);
    if (path.endsWith("/commands")) return json([]);
    if (path.endsWith("/callback")) return response.writeHead(204).end();
    if (path.includes("/webhooks/")) {
      outcomes.push(input.content);
      return json(raw(ids.general, toro, input.content));
    }
    json({ message: `unhandled ${path}` }, 404);
  });
  await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
  const port = (http.address() as AddressInfo).port;

  const raw = (channelId: string, author: unknown, content: string, extra: object = {}) => ({
    id: String(++nextId),
    channel_id: channelId,
    author,
    content,
    timestamp: SENT_AT,
    edited_timestamp: null,
    tts: false,
    mention_everyone: false,
    mentions: [...content.matchAll(/<@(\d+)>/g)].map(([, id]) =>
      [toro, amy, bob].find((u) => u.id === id)!,
    ),
    mention_roles: [],
    attachments: [],
    embeds: [],
    pinned: false,
    type: 0,
    ...extra,
  });
  const dispatch = (t: string, d: unknown) =>
    socket!.send(JSON.stringify({ op: 0, t, s: ++sequence, d }));

  const sockets = new WebSocketServer({ server: http });
  let ready = 0;
  sockets.on("connection", (connected) => {
    socket = connected;
    connected.send(JSON.stringify({ op: 10, d: { heartbeat_interval: 40_000 } }));
    connected.on("message", (data) => {
      const { op } = JSON.parse(String(data));
      if (op === 1) connected.send(JSON.stringify({ op: 11 }));
      if (op !== 2) return;
      dispatch("READY", {
        v: 10,
        user: toro,
        guilds: [{ id: GUILD, unavailable: true }],
        session_id: "s",
        resume_gateway_url: `ws://127.0.0.1:${port}`,
        application: { id: BOT, flags: 0 },
      });
      dispatch("GUILD_CREATE", {
        id: GUILD,
        name: "bullpen",
        owner_id: amy.id,
        roles: [{ id: GUILD, name: "@everyone", permissions: "0", position: 0, colors: {} }],
        emojis: [],
        stickers: [],
        features: [],
        members: [],
        member_count: 2,
        channels: [channel(ids.general, 0), channel(ids.hangout, 0)],
        threads: [thread],
        presences: [],
        voice_states: [],
      });
      ready++;
    });
  });

  const say = (channelId: string, author: any, content: string, extra: object = {}) => {
    const message = raw(channelId, author, content, { guild_id: GUILD, ...extra });
    messages.set(message.id, message);
    dispatch("MESSAGE_CREATE", message);
    return message.id as string;
  };

  return {
    api: `http://127.0.0.1:${port}`,
    sent,
    outcomes,
    outsider,
    raw,
    messages,
    say,
    failNextSends: (count: number) => (failSends = count),
    connected: (times = 1) => until(() => ready >= times, "the gateway"),
    lastBotMessage: () => [...messages.values()].findLast((m) => m.author.id === BOT),
    command: (name: string, channelId: string) =>
      dispatch("INTERACTION_CREATE", {
        id: String(++nextId),
        application_id: BOT,
        type: 2,
        token: "t",
        version: 1,
        guild_id: GUILD,
        channel_id: channelId,
        channel: channel(channelId, 0),
        member: { user: amy, roles: [], permissions: "0", joined_at: null },
        data: { id: "1", name, type: 1 },
        entitlements: [],
        authorizing_integration_owners: {},
      }),
    close: () => {
      sockets.clients.forEach((client) => client.terminate());
      http.closeAllConnections();
      http.close();
    },
  };
};

type Turn = string | { status: number } | { tool: string; args: object };
export type Script = (input: {
  last: string;
  system: string;
  users: string[];
  role: string;
}) => Turn | Promise<Turn>;

export const fakeModel = async (script: Script) => {
  const requests: { users: string[]; last: string }[] = [];
  const content = (value: any): string =>
    typeof value === "string" ? value : (value ?? []).map((part: any) => part.text ?? "").join("");
  const http = createServer(async (request, response) => {
    const { messages } = await body(request);
    const input = {
      last: content(messages.at(-1).content),
      role: messages.at(-1).role as string,
      system: messages
        .filter((m: any) => m.role === "system")
        .map((m: any) => content(m.content))
        .join("\n"),
      users: messages.filter((m: any) => m.role === "user").map((m: any) => content(m.content)),
    };
    requests.push(input);
    const turn = await script(input);
    if (typeof turn === "object" && "status" in turn)
      return response.writeHead(turn.status).end("{}");
    response.writeHead(200, { "content-type": "text/event-stream" });
    const chunk = (delta: object, finish_reason: string | null = null) =>
      response.write(
        `data: ${JSON.stringify({ id: "x", object: "chat.completion.chunk", created: 1, model: "m", choices: [{ index: 0, delta, finish_reason }] })}\n\n`,
      );
    if (typeof turn === "string") {
      chunk({ role: "assistant", content: turn });
      chunk({}, "stop");
    } else {
      const fn = { name: turn.tool, arguments: JSON.stringify(turn.args) };
      chunk({
        role: "assistant",
        tool_calls: [{ index: 0, id: `c${requests.length}`, type: "function", function: fn }],
      });
      chunk({}, "tool_calls");
    }
    response.end("data: [DONE]\n\n");
  });
  await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
  return {
    requests,
    url: `http://127.0.0.1:${(http.address() as AddressInfo).port}/v1`,
    close: () => {
      http.closeAllConnections();
      http.close();
    },
  };
};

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
          input: ["text"],
          cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
          contextWindow: 128_000,
          maxTokens: 4096,
        },
      ],
      api: openAICompletionsApi(),
    }),
  );
  return Layer.succeed(Model, {
    models,
    ref: { provider: "fake", modelId: "m" },
    contextWindow: 128_000,
  });
};

export const bot = (options: { discord: string; model: string; state: string }) =>
  Gateway.layer.pipe(
    Layer.provideMerge(Sessions.layer),
    Layer.provide(Layer.mergeAll(model(options.model), Outbound.layer)),
    Layer.provideMerge(Settings.layer),
    Layer.provide(
      ConfigProvider.layer(
        ConfigProvider.fromUnknown({
          DISCORD_TOKEN: "token",
          DISCORD_API: options.discord,
          DISCORD_GUILD_ID: GUILD,
          ELTORO_OPEN_CHANNELS: ids.hangout,
          ELTORO_STATE: options.state,
        }),
      ),
    ),
  );
