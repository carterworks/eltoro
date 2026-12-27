import { type ChildProcess, spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test as base } from "vitest";
import { amy, BOT, bob, fakeDiscord, fakeModel, ids, type Script, until } from "./fakes.ts";

const mention = `<@${BOT}>`;
const quiet = () => new Promise((resolve) => setTimeout(resolve, 250));

const launch = async () => {
  const discord = await fakeDiscord();
  const world = {
    script: (({ last }) => `heard: ${last.split("\n").at(-1)}`) as Script,
    output: "",
    discord,
  };
  const model = await fakeModel((input) => world.script(input));
  const directory = await mkdtemp(join(tmpdir(), "eltoro-"));
  let child: ChildProcess;
  const start = () => {
    child = spawn(
      process.execPath,
      ["test/run-bot.ts", discord.api, model.url, join(directory, "eltoro.sqlite")],
      { stdio: ["ignore", "pipe", "pipe"] },
    );
    child.stdout!.on("data", (data) => (world.output += data));
    child.stderr!.on("data", (data) => (world.output += data));
  };
  const stop = (signal: NodeJS.Signals) =>
    new Promise<void>((resolve) => {
      if (child.exitCode !== null || child.signalCode !== null) return resolve();
      child.once("exit", () => resolve());
      child.kill(signal);
    });
  start();
  await discord.connected();
  return Object.assign(world, {
    model,
    start,
    stop,
    replies: (count: number) =>
      until(
        () => discord.sent.length >= count && discord.sent,
        () => `${count} replies; the bot logged ${world.output}`,
      ),
    close: async () => {
      await stop("SIGKILL");
      discord.close();
      model.close();
      await rm(directory, { recursive: true });
    },
  });
};

const test = base.extend<{ world: Awaited<ReturnType<typeof launch>> }>({
  world: async ({}, use) => {
    const world = await launch();
    await use(world);
    await world.close();
  },
});

test.concurrent("stays out of a conversation until mentioned, then knows what was said", async ({
  world,
  expect,
}) => {
  const { discord, model, replies } = world;
  discord.say(ids.general, amy, "the deploy is broken");
  await quiet();
  expect(model.requests).toHaveLength(0);
  const asked = discord.say(ids.general, bob, `${mention} what broke?`);
  const [reply] = await replies(1);
  expect(reply).toMatchObject({ channelId: ids.general, replyTo: asked });
  expect(model.requests[0]!.users).toEqual([
    "[2026-12-27 15:00] Amy <@301>\nthe deploy is broken",
    `[2026-12-27 15:00] Bob <@302>\n(mentions toro <@${BOT}>)\n${mention} what broke?`,
  ]);
});

test.concurrent("answers a reply to its own message even when the reply does not ping", async ({
  world,
  expect,
}) => {
  const { discord, model, replies } = world;
  discord.say(ids.general, amy, `${mention} hi`);
  await replies(1);
  const own = discord.lastBotMessage();
  discord.say(ids.general, bob, "go on", {
    type: 19,
    message_reference: { message_id: own.id, channel_id: ids.general, guild_id: "100" },
    referenced_message: own,
  });
  expect((await replies(2))[1]!.content).toBe("heard: go on");
  discord.say(ids.general, bob, "unrelated");
  await quiet();
  expect(discord.sent).toHaveLength(2);
});

test.concurrent("hears everything in an open channel and may say nothing", async ({
  world,
  expect,
}) => {
  const { discord, model, replies } = world;
  world.script = ({ last, system }) => {
    expect(system).toContain("Silence is the default");
    return last.includes("lunch") ? { tool: "stay_silent", args: {} } : "42";
  };
  discord.say(ids.hangout, amy, "lunch?");
  await until(() => model.requests.length === 1, "the first request");
  await quiet();
  expect(discord.sent).toHaveLength(0);
  discord.say(ids.hangout, amy, "what is six times seven");
  expect((await replies(1))[0]!.content).toBe("42");
  expect(model.requests).toHaveLength(2);
});

test.concurrent("gives a thread its own session, opened with the message it started from", async ({
  world,
  expect,
}) => {
  const { discord, model, replies } = world;
  discord.say(ids.general, amy, "unrelated chatter");
  discord.messages.set(ids.thread, discord.raw(ids.general, amy, "the bug", { id: ids.thread }));
  discord.say(ids.thread, bob, `${mention} fix it`);
  await replies(1);
  expect(model.requests[0]!.users.map((u) => u.split("\n").at(-1))).toEqual([
    "the bug",
    `${mention} fix it`,
  ]);
});

test.concurrent("ignores other servers, bots and strangers' DMs, but answers a member's DM", async ({
  world,
  expect,
}) => {
  const { discord, model, replies } = world;
  discord.say(ids.general, amy, `${mention} a`, { guild_id: "101" });
  discord.say(ids.general, { ...amy, id: "777", bot: true }, `${mention} b`);
  discord.say(ids.dm, discord.outsider, "c", { guild_id: undefined, channel_type: 1 });
  await quiet();
  expect(model.requests).toHaveLength(0);
  discord.say(ids.dm, amy, "d", { guild_id: undefined, channel_type: 1 });
  expect((await replies(1))[0]).toMatchObject({ channelId: ids.dm, content: "heard: d" });
});

test.concurrent("folds messages sent while it works into one reply", async ({ world, expect }) => {
  const { discord, model, replies } = world;
  let release = () => {};
  const held = new Promise<void>((resolve) => (release = resolve));
  world.script = async ({ last, role }) => {
    if (last.includes("start")) {
      await held;
      return { tool: "find_person", args: { name: "amy" } };
    }
    return role === "user" ? "did both" : "too early";
  };
  discord.say(ids.general, amy, `${mention} start`);
  await until(() => model.requests.length === 1, "the first request");
  discord.say(ids.general, amy, `${mention} and also this`);
  await quiet();
  release();
  expect((await replies(1))[0]!.content).toBe("did both");
  await quiet();
  expect(discord.sent).toHaveLength(1);
});

test.concurrent("finishes and posts a reply once after being killed mid-answer", async ({
  world,
  expect,
}) => {
  const { discord, model, replies } = world;
  let killed = false;
  world.script = async () => {
    if (!killed) await new Promise(() => {});
    return "survived";
  };
  const asked = discord.say(ids.general, amy, `${mention} long job`);
  await until(() => model.requests.length === 1, "the first request");
  await world.stop("SIGKILL");
  killed = true;
  world.start();
  expect((await replies(1))[0]).toMatchObject({ content: "survived", replyTo: asked });
  await world.stop("SIGTERM");
  world.start();
  await discord.connected(3);
  await quiet();
  expect(discord.sent).toHaveLength(1);
}, 15_000);

test.concurrent("keeps a reply Discord could not take and posts it after a restart", async ({
  world,
  expect,
}) => {
  const { discord, model, replies } = world;
  discord.failNextSends(4);
  discord.say(ids.general, amy, `${mention} hello`);
  await until(() => world.output.includes("reply not delivered"), "the failed send");
  await world.stop("SIGTERM");
  world.start();
  expect((await replies(1))[0]!.content).toBe(`heard: ${mention} hello`);
}, 15_000);

test.concurrent("learns aliases on request and still finds people after a rename", async ({
  world,
  expect,
}) => {
  const { discord, model, replies } = world;
  world.script = ({ last, role }) => {
    if (role === "tool") return last;
    if (last.includes("call me"))
      return { tool: "add_alias", args: { person: "<@301>", alias: "Captain" } };
    return { tool: "find_person", args: { name: "captain" } };
  };
  discord.say(ids.general, amy, `${mention} call me Captain`);
  expect((await replies(1))[0]!.content).toBe("Aliases: Captain");
  discord.say(ids.general, { ...amy, global_name: "Amelia" }, `${mention} who is captain`);
  expect((await replies(2))[1]!.content).toBe(
    '{"mention":"<@301>","username":"amy","name":"Amelia","aliases":["Captain"]}',
  );
});

test.concurrent("/stop cancels the work and /reset forgets the conversation", async ({
  world,
  expect,
}) => {
  const { discord, model, replies } = world;
  world.script = ({ last }) => (last.includes("forever") ? new Promise(() => {}) : "ok");
  discord.say(ids.general, amy, `${mention} work forever`);
  await until(() => model.requests.length === 1, "the first request");
  discord.command("stop", ids.general);
  await until(() => discord.outcomes.includes("stopped."), "the stop");
  discord.command("reset", ids.general);
  await until(() => discord.outcomes.length === 2, "the reset");
  expect(discord.sent).toHaveLength(0);
  discord.say(ids.general, amy, `${mention} hello again`);
  await replies(1);
  expect(model.requests.at(-1)!.users).toHaveLength(1);
});

test.concurrent("reports a failure only to someone who asked", async ({ world, expect }) => {
  const { discord, model, replies } = world;
  world.script = () => ({ status: 400 });
  discord.say(ids.hangout, amy, "just chatting");
  await until(() => model.requests.length === 1, "the first request");
  await quiet();
  expect(discord.sent).toHaveLength(0);
  discord.say(ids.general, amy, `${mention} help`);
  expect((await replies(1))[0]!.content).toContain("something broke");
});
