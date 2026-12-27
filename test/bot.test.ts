import { describe, expect, it } from "@effect/vitest";
import { Deferred, Effect } from "effect";
import { amy, BOT, bob, GUILD, ids, mallory, until } from "./fakes.ts";
import { makeWorld, quiet } from "./world.ts";

const mention = `<@${BOT}>`;
const TIMEOUT = 25_000;

describe.concurrent("el toro", () => {
  it.live(
    "stays out of a conversation until mentioned, then knows what was said",
    () =>
      Effect.gen(function* () {
        const { discord, model, replies } = yield* makeWorld;
        yield* discord.say(ids.general, amy, "the deploy is broken");
        yield* quiet;
        expect(model.requests).toHaveLength(0);
        const asked = yield* discord.say(ids.general, bob, `${mention} what broke?`);
        expect((yield* replies(1))[0]).toMatchObject({ channelId: ids.general, replyTo: asked });
        expect(model.requests[0]!.users).toEqual([
          "[2026-12-27 15:00] Amy <@301>\nthe deploy is broken",
          `[2026-12-27 15:00] Bob <@302>\n(mentions toro <@${BOT}>)\n${mention} what broke?`,
        ]);
      }),
    TIMEOUT,
  );

  it.live(
    "answers a reply to its own message even when the reply does not ping",
    () =>
      Effect.gen(function* () {
        const { discord, replies } = yield* makeWorld;
        yield* discord.say(ids.general, amy, `${mention} hi`);
        yield* replies(1);
        yield* discord.say(ids.general, bob, "go on", {
          type: 19,
          referenced_message: discord.lastBotMessage(),
        });
        expect((yield* replies(2))[1]!.content).toBe("heard: go on");
        yield* discord.say(ids.general, bob, "unrelated");
        yield* quiet;
        expect(discord.sent).toHaveLength(2);
      }),
    TIMEOUT,
  );

  it.live(
    "hears everything in an open channel and may say nothing",
    () =>
      Effect.gen(function* () {
        const { discord, model, replies, requests, script } = yield* makeWorld;
        yield* script(({ last }) =>
          last.includes("lunch") ? { tool: "stay_silent", args: {} } : "42",
        );
        yield* discord.say(ids.hangout, amy, "lunch?");
        expect((yield* requests(1))[0]!.system).toContain("Silence is the default");
        yield* quiet;
        expect(discord.sent).toHaveLength(0);
        yield* discord.say(ids.hangout, amy, "what is six times seven");
        expect((yield* replies(1))[0]!.content).toBe("42");
        expect(model.requests).toHaveLength(2);
      }),
    TIMEOUT,
  );

  it.live(
    "gives a thread its own session, opened with the message it started from",
    () =>
      Effect.gen(function* () {
        const { discord, model, replies } = yield* makeWorld;
        yield* discord.say(ids.general, amy, "unrelated chatter");
        discord.messages.set(
          ids.thread,
          discord.raw(ids.general, amy, "the bug", { id: ids.thread }),
        );
        yield* discord.say(ids.thread, bob, `${mention} fix it`);
        yield* replies(1);
        expect(model.requests[0]!.users.map((said) => said.split("\n").at(-1))).toEqual([
          "the bug",
          `${mention} fix it`,
        ]);
      }),
    TIMEOUT,
  );

  it.live(
    "ignores other servers, bots and strangers' DMs, but answers a member's DM",
    () =>
      Effect.gen(function* () {
        const { discord, model, replies } = yield* makeWorld;
        const direct = { guild_id: undefined, member: undefined };
        yield* discord.say(ids.general, amy, `${mention} a`, { guild_id: `${GUILD}1` });
        yield* discord.say(ids.general, { ...amy, id: "777", bot: true }, `${mention} b`);
        yield* discord.say(ids.dm, mallory, "c", direct);
        yield* quiet;
        expect(model.requests).toHaveLength(0);
        yield* discord.say(ids.dm, amy, "d", direct);
        expect((yield* replies(1))[0]).toMatchObject({ channelId: ids.dm, content: "heard: d" });
      }),
    TIMEOUT,
  );

  it.live(
    "folds messages sent while it works into one reply",
    () =>
      Effect.gen(function* () {
        const { discord, replies, requests, script } = yield* makeWorld;
        const release = yield* Deferred.make<void>();
        yield* script(({ last, role }) =>
          last.includes("start")
            ? Effect.as(Deferred.await(release), { tool: "find_person", args: { name: "amy" } })
            : role === "user"
              ? "did both"
              : "too early",
        );
        yield* discord.say(ids.general, amy, `${mention} start`);
        yield* requests(1);
        yield* discord.say(ids.general, amy, `${mention} and also this`);
        yield* quiet;
        yield* Deferred.succeed(release, undefined);
        expect((yield* replies(1))[0]!.content).toBe("did both");
        yield* quiet;
        expect(discord.sent).toHaveLength(1);
      }),
    TIMEOUT,
  );

  it.live(
    "finishes and posts a reply once after being killed mid-answer",
    () =>
      Effect.gen(function* () {
        const { discord, replies, requests, restart, script } = yield* makeWorld;
        yield* script(() => Effect.never);
        const asked = yield* discord.say(ids.general, amy, `${mention} long job`);
        yield* requests(1);
        yield* restart(
          "SIGKILL",
          script(() => "survived"),
        );
        expect((yield* replies(1))[0]).toMatchObject({ content: "survived", replyTo: asked });
        yield* restart("SIGTERM");
        yield* quiet;
        expect(discord.sent).toHaveLength(1);
      }),
    TIMEOUT,
  );

  it.live(
    "posts a reply once Discord recovers, also across a restart",
    () =>
      Effect.gen(function* () {
        const { discord, output, replies, restart } = yield* makeWorld;
        yield* discord.failNextSends(1);
        yield* discord.say(ids.general, amy, `${mention} one`);
        expect((yield* replies(1))[0]!.content).toBe(`heard: ${mention} one`);
        yield* discord.failNextSends(1_000);
        yield* discord.say(ids.general, amy, `${mention} two`);
        yield* until(() => output().split("reply not posted").length > 2, output);
        yield* restart("SIGTERM", discord.failNextSends(0));
        expect((yield* replies(2))[1]!.content).toBe(`heard: ${mention} two`);
      }),
    TIMEOUT,
  );

  it.live(
    "learns aliases on request and still finds people after a rename",
    () =>
      Effect.gen(function* () {
        const { discord, replies, script } = yield* makeWorld;
        yield* script(({ last, role }) => {
          if (role === "tool") return last;
          return last.includes("call me")
            ? { tool: "add_alias", args: { person: "<@301>", alias: "Captain" } }
            : { tool: "find_person", args: { name: "captain" } };
        });
        yield* discord.say(ids.general, amy, `${mention} call me Captain`);
        expect((yield* replies(1))[0]!.content).toBe("Aliases: Captain");
        yield* discord.say(ids.general, amy, `${mention} who is captain`, {
          member: { nick: "Amelia" },
        });
        expect((yield* replies(2))[1]!.content).toBe(
          '{"mention":"<@301>","username":"amy","name":"Amelia","aliases":["Captain"]}',
        );
      }),
    TIMEOUT,
  );

  it.live(
    "/stop cancels the work and /reset forgets the conversation",
    () =>
      Effect.gen(function* () {
        const { discord, model, replies, requests, script } = yield* makeWorld;
        yield* script(({ last }) => (last.includes("forever") ? Effect.never : "ok"));
        yield* discord.say(ids.general, amy, `${mention} work forever`);
        yield* requests(1);
        yield* discord.command("stop", ids.general);
        yield* until(
          () => discord.outcomes.includes("stopped."),
          () => "the stop",
        );
        yield* discord.command("reset", ids.general);
        yield* until(
          () => discord.outcomes.length === 2,
          () => "the reset",
        );
        expect(discord.sent).toHaveLength(0);
        yield* discord.say(ids.general, amy, `${mention} hello again`);
        yield* replies(1);
        expect(model.requests.at(-1)!.users).toHaveLength(1);
      }),
    TIMEOUT,
  );

  it.live(
    "reports a failure only to someone who asked",
    () =>
      Effect.gen(function* () {
        const { discord, replies, requests, script } = yield* makeWorld;
        yield* script(() => ({ status: 400 }));
        yield* discord.say(ids.hangout, amy, "just chatting");
        yield* requests(1);
        yield* quiet;
        expect(discord.sent).toHaveLength(0);
        yield* discord.say(ids.general, amy, `${mention} help`);
        expect((yield* replies(1))[0]!.content).toContain("something broke");
      }),
    TIMEOUT,
  );
});
