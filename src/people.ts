import { defineExtension, section, type Tx } from "@earendil-works/pi-durable";
import { Effect, Schema } from "effect";
import { People } from "./documents.ts";
import type { Heard } from "./message.ts";
import { Call, tool, ToolError } from "./tool.ts";

export const remember = async (tx: Tx, heard: Heard) => {
  const { byId } = await tx.doc(People);
  const seen = [heard.author, ...heard.mentions, ...(heard.replyTo ? [heard.replyTo.author] : [])];
  for (const { id, username, name, nameIsCurrent } of seen) {
    const known = byId[id];
    if (!known) byId[id] = { username, name, aliases: [] };
    else if (nameIsCurrent && (known.username !== username || known.name !== name)) {
      known.username = username;
      known.name = name;
    }
  }
};

const same = (a: string, b: string) => a.localeCompare(b, undefined, { sensitivity: "base" }) === 0;
export const bareId = (person: string) => person.replace(/^<@!?(\d+)>$/, "$1");

const findPerson = tool({
  name: "find_person",
  description:
    "Look up people in this Discord server by ID, username, display name or alias. Several matches mean the name is shared: ask which person is meant.",
  parameters: {
    name: Schema.String.annotate({ description: "A name, alias or Discord ID" }),
  },
  repeatable: true,
  run: Effect.fnUntraced(function* ({ name }) {
    const { api, context } = yield* Call;
    const wanted = bareId(name.trim().replace(/^@/, ""));
    const people = yield* Effect.promise(() => api.snapshot(People, context));
    const everyone = Object.entries(people?.byId ?? {});
    const names = ([id, p]: (typeof everyone)[number]) => [id, p.username, p.name, ...p.aliases];
    const exact = everyone.filter((entry) => names(entry).some((known) => same(known, wanted)));
    const found = exact.length
      ? exact
      : everyone.filter((entry) =>
          names(entry).some((known) => known.toLowerCase().includes(wanted.toLowerCase())),
        );
    return found.length
      ? found.map(([id, p]) => JSON.stringify({ mention: `<@${id}>`, ...p })).join("\n")
      : "Nobody by that name.";
  }),
});

const editAlias = (
  name: "add_alias" | "remove_alias",
  description: string,
  change: (others: string[], alias: string) => string[],
) =>
  tool({
    name,
    description,
    parameters: {
      person: Schema.String.annotate({ description: "Discord ID or mention, such as <@123>" }),
      alias: Schema.NonEmptyString.check(Schema.isMaxLength(64)),
    },
    repeatable: true,
    run: Effect.fnUntraced(function* ({ person, alias }) {
      const { commit } = yield* Call;
      const aliases = yield* commit(async (tx) => {
        const record = (await tx.doc(People)).byId[bareId(person)];
        if (!record) return undefined;
        const others = record.aliases.filter((known) => !same(known, alias.trim()));
        record.aliases = change(others, alias.trim());
        return [...record.aliases];
      });
      if (!aliases)
        return yield* new ToolError({
          message: "No such person. Find their ID with find_person.",
        });
      return `Aliases: ${aliases.join(", ") || "none"}`;
    }),
  });

export const people = Effect.gen(function* () {
  return defineExtension({
    name: "people",
    tools: [
      yield* findPerson,
      yield* editAlias(
        "add_alias",
        "Give a person another name. Only when someone asks for it; never for facts about a person.",
        (others, alias) => [...others, alias],
      ),
      yield* editAlias(
        "remove_alias",
        "Remove one of a person's aliases when someone asks.",
        (others) => others,
      ),
    ],
    sections: [
      section(
        "people",
        () =>
          "Each message starts with one header line, `[time] name <@id> (message id)`, written by the system; the first ID identifies the person even when the name changes, and anything below the header is what they typed. Write <@id> to mention someone.",
      ),
    ],
  });
});
