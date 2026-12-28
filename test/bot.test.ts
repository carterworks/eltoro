import { rmSync } from "node:fs";
import { createServer, type Server } from "node:net";
import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "@effect/vitest";
import { Deferred, Effect, Stream } from "effect";
import { amy, BOT, bob, GUILD, ids, mallory, until } from "./fakes.ts";
import { makeWorld, quiet } from "./world.ts";

const mention = `<@${BOT}>`;
const TIMEOUT = 25_000;
const DOT = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==",
  "base64",
);
const react = (emoji: string, transcript: string, done: boolean) => ({
  message: transcript.match(/\(message (\d+)\)/)![1],
  emoji,
  done,
});

describe.concurrent("el toro", () => {
  it.live(
    "stays out of a conversation until mentioned, then knows what was said",
    () =>
      Effect.gen(function* () {
        const { discord, model, replies } = yield* makeWorld;
        const told = yield* discord.say(ids.general, amy, "the deploy is broken");
        yield* quiet;
        expect(model.requests).toHaveLength(0);
        const asked = yield* discord.say(ids.general, bob, `${mention} what broke?`);
        expect((yield* replies(1))[0]).toMatchObject({ channelId: ids.general, replyTo: asked });
        expect(model.requests[0]!.users).toEqual([
          `[2026-12-27 15:00] Amy <@301> (message ${told})\nthe deploy is broken`,
          `[2026-12-27 15:00] Bob <@302> (message ${asked})\n(mentions toro <@${BOT}>)\n${mention} what broke?`,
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

  it.live(
    "works on files and commands, and shows the model what went wrong",
    () =>
      Effect.gen(function* () {
        const { directory, discord, files, model, replies, script } = yield* makeWorld;
        const steps = [
          { tool: "write", args: { path: "a/b.txt", content: "one\ntwo\nthree" } },
          { tool: "edit", args: { path: "a/b.txt", old_text: "two", new_text: "$& 2" } },
          { tool: "edit", args: { path: "a/b.txt", old_text: "e", new_text: "x" } },
          { tool: "read", args: { path: "a/b.txt", from_line: 2, lines: 1 } },
          { tool: "bash", args: { command: "pwd; echo oops >&2; (sleep 30 &) ; exit 3" } },
          { tool: "bash", args: { command: "echo begun; sleep 30", timeout: 1 } },
          { tool: "bash", args: { command: "seq 100000" } },
          { tool: "bash", args: { command: "printf '%%PDF-1.7\\n\\377\\376\\0' > plan.pdf" } },
          { tool: "read", args: { path: "plan.pdf" } },
        ];
        let step = 0;
        yield* script(() => steps[step++] ?? "done");
        yield* discord.say(ids.general, amy, `${mention} go`);
        yield* replies(1);
        const results = model.requests.slice(1).map(({ last }) => last);
        expect(results.slice(0, 6)).toEqual([
          "Wrote a/b.txt.",
          "Edited a/b.txt.",
          expect.stringContaining("it matched 3 times"),
          "$& 2\n[More follows; continue with from_line 3]",
          expect.stringMatching(/\/workspace\n(.*\n)*.*Exit code 3\./),
          expect.stringMatching(/begun\n+Stopped after 1 seconds\./),
        ]);
        expect(results[4]).toContain("oops");
        expect(results[6]).toContain("100000");
        expect(results[8]).toContain("plan.pdf is not text or an image");
        expect(results[6]!.length).toBeLessThan(60_000);
        expect(yield* files.readFileString(`${directory}/workspace/a/b.txt`)).toBe(
          "one\n$& 2\nthree",
        );
      }),
    TIMEOUT,
  );

  it.live(
    "saves attachments on the machine and shows images to the model",
    () =>
      Effect.gen(function* () {
        const { directory, discord, files, model, replies } = yield* makeWorld;
        const text = new TextEncoder().encode("hello from a file");
        const broken = new TextEncoder().encode("not a picture");
        const asked = yield* discord.say(ids.general, amy, `${mention} look`, {
          attachments: [
            discord.upload("dot.png", "image/png", DOT),
            discord.upload("broken.png", "image/png", broken),
            discord.upload("notes.txt", "text/plain", text),
          ],
        });
        yield* replies(1);
        const folder = `${directory}/attachments/${asked}`;
        expect(model.requests[0]!.images).toBe(1);
        expect(model.requests[0]!.last).toContain(`${folder}/1-dot.png, ${folder}/2-broken.png`);
        expect(yield* files.readFileString(`${folder}/3-notes.txt`)).toBe("hello from a file");
      }),
    TIMEOUT,
  );

  it.live(
    "reacts, sometimes as the whole reply, and posts files",
    () =>
      Effect.gen(function* () {
        const { discord, model, replies, requests, script } = yield* makeWorld;
        yield* script(({ last, role }) => {
          if (last.includes("nice")) return { tool: "react", args: react("🐂", last, true) };
          if (last.includes("bull")) return { tool: "react", args: react(":bull:", last, false) };
          if (role === "tool" && last === "Reacted.")
            return { tool: "bash", args: { command: "echo 1,2 > table.csv" } };
          if (role === "tool" && last.startsWith("Done"))
            return { tool: "send_file", args: { path: "table.csv", caption: "here" } };
          return last;
        });
        const nice = yield* discord.say(ids.general, amy, `${mention} nice`);
        yield* until(
          () => discord.reactions.length === 1,
          () => "the reaction",
        );
        yield* quiet;
        expect(discord.sent).toHaveLength(0);
        expect(model.requests).toHaveLength(1);
        const bull = yield* discord.say(ids.general, amy, `${mention} bull`);
        expect((yield* replies(2)).map(({ content, file }) => [content, file])).toEqual([
          ["here", { name: "table.csv", text: "1,2\n" }],
          ["Sent.", undefined],
        ]);
        yield* requests(5);
        expect(discord.reactions).toEqual([
          `${ids.general} ${nice} 🐂`,
          `${ids.general} ${bull} Bull:55`,
        ]);
      }),
    TIMEOUT,
  );

  it.live(
    "searches and reads the web",
    () =>
      Effect.gen(function* () {
        const { discord, replies, script } = yield* makeWorld;
        yield* script(({ last, role }) => {
          if (role === "user") return { tool: "web_search", args: { query: "bulls" } };
          return last.includes("about bulls")
            ? { tool: "web_read", args: { url: "https://a.example" } }
            : last;
        });
        yield* discord.say(ids.general, amy, `${mention} look it up`);
        expect((yield* replies(2)).map(({ content }) => content)).toEqual([
          "https://a.example\nhttps://a.example",
          "page text",
        ]);
      }),
    TIMEOUT,
  );

  it.live(
    "runs scheduled tasks once each, also one that came due while it was down",
    () =>
      Effect.gen(function* () {
        const { discord, model, replies, restart, script } = yield* makeWorld;
        const inSeconds = (seconds: number) =>
          new Date(Date.now() + seconds * 1000)
            .toLocaleString("sv-SE", { timeZone: "America/Denver" })
            .replace(" ", "T");
        yield* script(({ last, role }) => {
          if (role === "tool" || last.startsWith("[system]")) return last;
          const [, seconds, task] = last.match(/in (\d+): (.*)/)!;
          return {
            tool: "schedule_task",
            args: { task, at: inSeconds(Number(seconds)), requested_by: "<@301>" },
          };
        });
        yield* discord.say(ids.general, amy, `${mention} in 2: feed the bull`);
        const [, first] = yield* replies(2);
        expect(first).toMatchObject({ channelId: ids.general, replyTo: undefined });
        expect(first!.content).toContain("Scheduled task 1, set up by <@301>");
        expect(first!.content).toContain("feed the bull");
        yield* discord.say(ids.general, amy, `${mention} in 2: brush the bull`);
        yield* replies(3);
        yield* restart("SIGKILL", Effect.sleep("2 seconds"));
        expect((yield* replies(4))[3]!.content).toContain("brush the bull");
        yield* Effect.sleep("1500 millis");
        expect(discord.sent).toHaveLength(4);
        yield* script(({ role, last }) =>
          role === "tool" ? last : { tool: "list_tasks", args: {} },
        );
        yield* discord.say(ids.general, amy, `${mention} what is left?`);
        expect((yield* replies(5))[4]!.content).toBe("There are no scheduled tasks.");
        expect(model.requests.filter(({ last }) => last.startsWith("[system]"))).toHaveLength(2);
      }),
    TIMEOUT,
  );

  it.live(
    "lets anyone change a repeating task and records who did",
    () =>
      Effect.gen(function* () {
        const { discord, replies, script } = yield* makeWorld;
        const steps = [
          {
            tool: "schedule_task",
            args: { task: "news", cron: "0 9 * * 1-5", requested_by: "301" },
          },
          { tool: "schedule_task", args: { task: "spam", cron: "* * * * *", requested_by: "301" } },
          { tool: "change_task", args: { id: "1", paused: true, requested_by: "302" } },
          { tool: "delete_task", args: { id: "1", requested_by: "302" } },
        ];
        const seen: string[] = [];
        let step = 0;
        yield* script(({ last }) => {
          seen.push(last);
          return steps[step++] ?? "done";
        });
        yield* discord.say(ids.general, amy, `${mention} go`);
        yield* replies(1);
        expect(JSON.parse(seen[1]!)).toMatchObject({
          id: "1",
          cron: "0 9 * * 1-5",
          created_by: "<@301>",
          next: expect.stringContaining("T09:00:00"),
        });
        expect(seen[2]).toBe("Tasks can run at most every 5 minutes.");
        expect(JSON.parse(seen[3]!)).toMatchObject({
          next: "paused",
          last_changed_by: "<@302>",
        });
        expect(seen[4]).toMatch(/^Deleted: /);
      }),
    TIMEOUT,
  );

  it.live(
    "answers whoever was waiting behind a request that failed",
    () =>
      Effect.gen(function* () {
        const { discord, replies, requests, script } = yield* makeWorld;
        const release = yield* Deferred.make<void>();
        yield* script(({ last }) =>
          last.includes("doomed")
            ? Effect.as(Deferred.await(release), { status: 400 })
            : `heard: ${last.split("\n").at(-1)}`,
        );
        yield* discord.say(ids.general, amy, `${mention} doomed`);
        yield* requests(1);
        yield* discord.say(ids.general, bob, `${mention} hi`);
        yield* quiet;
        yield* Deferred.succeed(release, undefined);
        const said = (yield* replies(2)).map(({ content }) => content);
        expect(said).toEqual([expect.stringContaining("something broke"), `heard: ${mention} hi`]);
      }),
    TIMEOUT,
  );

  it.live(
    "gets its shell back after the shell process was killed or impersonated",
    () =>
      Effect.gen(function* () {
        const { directory, discord, replies, restartHands, script } = yield* makeWorld;
        yield* script(({ last, role }) =>
          role === "tool" ? last : { tool: "bash", args: { command: "echo moo" } },
        );
        yield* discord.say(ids.general, amy, `${mention} one`);
        yield* replies(1);
        const impostor = Effect.acquireUseRelease(
          Effect.callback<Server>((resume) => {
            const socket = `${directory}/hands.sock`;
            rmSync(socket);
            const server = createServer((client) => {
              client.on("error", () => {});
              client.write("null\n");
            }).listen(socket, () => resume(Effect.succeed(server)));
          }),
          () => Effect.sleep("1 second"),
          (server) => Effect.sync(() => server.close()),
        );
        yield* restartHands(impostor);
        yield* Effect.sleep("2 seconds");
        yield* discord.say(ids.general, amy, `${mention} two`);
        expect((yield* replies(2))[1]!.content.trim()).toBe("moo");
      }),
    TIMEOUT,
  );

  it.live(
    "refuses a message ID that would redirect the request",
    () =>
      Effect.gen(function* () {
        const { discord, replies, script } = yield* makeWorld;
        yield* script(({ last, role }) =>
          role === "tool"
            ? last
            : {
                tool: "react",
                args: { message: "../../777/messages/1", emoji: "🐂", done: false },
              },
        );
        yield* discord.say(ids.general, amy, `${mention} go`);
        yield* replies(1);
        expect(discord.reactions).toEqual([]);
      }),
    TIMEOUT,
  );

  it.live(
    "exits when its storage fails, so that it is started afresh",
    () =>
      Effect.gen(function* () {
        const { discord, exited, options } = yield* makeWorld;
        const blocker = new DatabaseSync(options.state, { timeout: 5_000 });
        yield* Effect.addFinalizer(() => Effect.sync(() => blocker.close()));
        blocker.exec("begin immediate");
        yield* discord.say(ids.general, amy, `${mention} hi`);
        expect(yield* exited).toBe(1);
      }),
    TIMEOUT,
  );

  it.live(
    "answers what it missed while it was down, in every kind of channel",
    () =>
      Effect.gen(function* () {
        const { discord, model, replies, restart } = yield* makeWorld;
        const direct = { guild_id: undefined, member: undefined };
        yield* discord.say(ids.dm, amy, "zero", direct);
        yield* replies(1);
        yield* restart(
          "SIGTERM",
          Effect.sync(() => {
            for (let i = 0; i < 120; i++) discord.past(ids.general, bob, `chatter ${i}`);
            discord.past(ids.general, amy, `${mention} one`);
            discord.past(ids.hangout, bob, "two");
            discord.past(ids.dm, amy, "three");
            discord.past(ids.archived, amy, `${mention} four`);
          }),
        );
        const said = (yield* replies(5))
          .slice(1)
          .map(({ channelId, content }) => [channelId, content]);
        expect(new Map(said as [string, string][])).toEqual(
          new Map([
            [ids.general, `heard: ${mention} one`],
            [ids.hangout, "heard: two"],
            [ids.dm, "heard: three"],
            [ids.archived, `heard: ${mention} four`],
          ]),
        );
        const chatter = model.requests.find(({ last }) => last.endsWith("one"))!.users;
        expect(chatter.slice(0, -1).map((text) => text.split("\n").at(-1))).toEqual(
          Array.from({ length: 120 }, (_, i) => `chatter ${i}`),
        );
        yield* restart("SIGKILL");
        yield* quiet;
        expect(discord.sent).toHaveLength(5);
        yield* restart(
          "SIGTERM",
          Effect.andThen(
            discord.failHistory(ids.dm),
            Effect.sync(() => discord.past(ids.hangout, bob, "five")),
          ),
        );
        expect((yield* replies(6))[5]!.content).toBe("heard: five");
      }),
    TIMEOUT,
  );

  it.live(
    "keeps messages that were still waiting for an attachment when it was killed",
    () =>
      Effect.gen(function* () {
        const { discord, replies, restart } = yield* makeWorld;
        yield* quiet;
        yield* discord.stallDownloads(true);
        const notes = discord.upload("a.txt", "text/plain", new TextEncoder().encode("a"));
        yield* discord.say(ids.general, amy, `${mention} read this`, { attachments: [notes] });
        yield* discord.say(ids.general, bob, `${mention} and me`);
        yield* quiet;
        yield* restart("SIGKILL", discord.stallDownloads(false));
        yield* until(
          () => discord.sent.some(({ content }) => content.endsWith("and me")),
          () => `Bob's answer, not ${JSON.stringify(discord.sent)}`,
        );
        expect(yield* replies(1)).not.toHaveLength(0);
      }),
    TIMEOUT,
  );

  it.live(
    "keeps answering elsewhere while one channel is stuck, and loses nothing there",
    () =>
      Effect.gen(function* () {
        const { discord, model, replies, restart } = yield* makeWorld;
        yield* quiet;
        yield* restart(
          "SIGTERM",
          Effect.andThen(
            discord.failHistory(ids.general),
            Effect.sync(() => discord.past(ids.general, amy, `${mention} missed`)),
          ),
        );
        yield* discord.say(ids.general, amy, `${mention} later`);
        yield* discord.stallDownloads(true);
        const notes = discord.upload("a.txt", "text/plain", new TextEncoder().encode("a"));
        yield* discord.say(ids.thread, amy, `${mention} read this`, { attachments: [notes] });
        yield* discord.say(ids.hangout, bob, "hello");
        yield* discord.command("stop", ids.hangout);
        expect((yield* replies(1))[0]!.content).toBe("heard: hello");
        yield* until(
          () => discord.outcomes.length > 0,
          () => "an answer to /stop",
        );
        yield* discord.failHistory();
        const { content } = (yield* until(
          () => discord.sent.find(({ channelId }) => channelId === ids.general),
          () => `an answer in the broken channel, not ${JSON.stringify(discord.sent)}`,
        ))!;
        expect(content).toMatch(/missed|later/);
        yield* until(
          () => model.requests.some(({ users }) => /missed[^]*later/.test(users.join("\n"))),
          () => "both messages, in order",
        );
      }),
    TIMEOUT,
  );

  it.live(
    "hears what it missed first, also when a reconnect interrupts that",
    () =>
      Effect.gen(function* () {
        const { discord, model, replies, restart } = yield* makeWorld;
        yield* discord.say(ids.general, amy, `${mention} zero`);
        yield* replies(1);
        yield* restart(
          "SIGTERM",
          Effect.gen(function* () {
            yield* discord.stallDownloads(true);
            const id = discord.past(ids.general, amy, `${mention} missed one`);
            const notes = discord.upload("a.txt", "text/plain", new TextEncoder().encode("a"));
            discord.messages.get(id).attachments = [notes];
            discord.past(ids.general, bob, "missed two");
          }),
        );
        yield* quiet;
        yield* discord.say(ids.general, bob, `${mention} live`);
        yield* quiet;
        yield* discord.stallDownloads(false);
        yield* discord.sendReady;
        const { users } = (yield* until(
          () => model.requests.find((request) => request.users.join("").includes("live")),
          () => "a request with the live message",
        ))!;
        expect(users.join("\n").match(/zero|missed one|missed two|live/g)).toEqual([
          "zero",
          "missed one",
          "missed two",
          "live",
        ]);
      }),
    TIMEOUT,
  );

  it.live(
    "posts each paragraph once as it is written, and takes back what was not the answer",
    () =>
      Effect.gen(function* () {
        const { discord, replies, script } = yield* makeWorld;
        const pause = Stream.fromEffectDrain(Effect.sleep("1 second"));
        const written = yield* Deferred.make<void>();
        yield* script(({ role, last }) =>
          role === "tool"
            ? Stream.make("sure!\n\nanswer to ").pipe(
                Stream.concat(Stream.fromEffectDrain(Deferred.await(written))),
                Stream.concat(Stream.make("amy")),
              )
            : last.endsWith("and me")
              ? "sure!\n\nanswer to bob"
              : {
                  tool: "bash",
                  args: { command: "true" },
                  saying: Stream.concat(Stream.make("let me look.\n\nthen i will check"), pause),
                },
        );
        const amys = yield* discord.say(ids.hangout, amy, "go");
        yield* replies(2);
        expect(discord.typing).toContain(ids.hangout);
        expect(discord.deleted).toEqual(["let me look."]);
        const bobs = yield* discord.say(ids.hangout, bob, "and me");
        yield* Effect.sleep("1 second");
        expect(discord.sent).toHaveLength(2);
        yield* Deferred.succeed(written, undefined);
        yield* replies(5);
        yield* Effect.sleep("500 millis");
        expect(discord.sent.map(({ content, replyTo }) => [content, replyTo])).toEqual([
          ["let me look.", amys],
          ["sure!", amys],
          ["answer to amy", undefined],
          ["sure!", bobs],
          ["answer to bob", undefined],
        ]);
        expect(discord.deleted).toEqual(["let me look."]);
      }),
    TIMEOUT,
  );

  it.live(
    "leaves exactly the final answer in the channel, however slow Discord is",
    () =>
      Effect.gen(function* () {
        const { discord, model, script } = yield* makeWorld;
        const pause = Stream.fromEffectDrain(Effect.sleep("400 millis"));
        const writing = (text: string) => Stream.concat(Stream.make(text), pause);
        yield* discord.slowSends(300);
        yield* script(({ last }) => ({
          tool: "react",
          args: { message: last.match(/message (\d+)/)![1], emoji: "🐂", done: true },
          saying: writing("the answer is 42.\n\nbecause of math.\n\nbye now"),
        }));
        yield* discord.say(ids.hangout, amy, "a question");
        yield* Effect.sleep("2500 millis");
        const answer = ["the answer is 42.", "because of math.", "bye now"];
        expect(discord.visible()).toEqual(answer);
        expect(discord.deleted).toEqual([]);

        yield* script(() => ({
          tool: "stay_silent",
          args: {},
          saying: writing("not for me.\n\ni will stay silent"),
        }));
        yield* discord.say(ids.hangout, amy, "hey bob");
        yield* Effect.sleep("2 seconds");
        expect(discord.deleted).toEqual(["not for me."]);

        const before = model.requests.length;
        yield* script(() =>
          model.requests.length > before + 1
            ? { status: 400 }
            : Stream.concat(writing("half an answer.\n\nand then"), Stream.die("cut")),
        );
        yield* discord.say(ids.hangout, amy, "another question");
        yield* until(
          () => discord.deleted.length === 2,
          () => `the half answer deleted, not ${JSON.stringify(discord.sent)}`,
        );
        expect(discord.visible()).toEqual(answer);
      }),
    TIMEOUT,
  );

  it.live(
    "compacts a long conversation from its cached request, just before the cache expires",
    () =>
      Effect.gen(function* () {
        const { discord, model, replies, requests, script } = yield* makeWorld;
        yield* script(({ last }) => (last.startsWith("[system]") ? "the notes" : "ok"));
        const chat = (count: number) =>
          Effect.forEach(Array.from({ length: count }), () =>
            discord.say(ids.general, bob, "moo ".repeat(25_000)),
          );
        yield* chat(6);
        yield* discord.say(ids.general, amy, `${mention} hi`);
        yield* replies(1);
        yield* chat(2);
        yield* Effect.sleep("2 seconds");
        expect(model.requests).toHaveLength(1);
        const [asked, compacting] = (yield* requests(2)).map(({ body }) => body);
        expect(compacting!.tools).toEqual(asked!.tools);
        expect(compacting!.messages.slice(0, asked!.messages.length)).toEqual(asked!.messages);
        yield* Effect.sleep("1 second");
        yield* discord.say(ids.general, amy, `${mention} still there?`);
        yield* replies(2);
        const { users } = (yield* requests(3))[2]!;
        expect(users.join("")).toContain("the notes");
        expect(users.join("").length).toBeLessThan(250_000);
        yield* Effect.sleep("4 seconds");
        expect(model.requests).toHaveLength(3);
      }),
    TIMEOUT,
  );
});
