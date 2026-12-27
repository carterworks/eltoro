import { defineExtension, defineTool, section } from "@earendil-works/pi-durable";
import type { Tx } from "@earendil-works/pi-durable";
import { obj, str } from "@earendil-works/pi-schema";
import { People } from "./documents.ts";
import type { Heard, Person } from "./message.ts";

export const text = (value: string) => [{ type: "text" as const, text: value }];

export const remember = async (tx: Tx, heard: Heard) => {
  const { byId } = await tx.doc(People);
  const seen: Person[] = [heard.author, ...heard.mentions];
  if (heard.replyTo) seen.push(heard.replyTo.author);
  for (const { id, username, name } of seen) {
    const known = byId[id];
    if (!known) byId[id] = { username, name, aliases: [] };
    else if (known.username !== username || known.name !== name) {
      known.username = username;
      known.name = name;
    }
  }
};

const same = (a: string, b: string) => a.localeCompare(b, undefined, { sensitivity: "base" }) === 0;
const bareId = (person: string) => person.replace(/^<@!?(\d+)>$/, "$1");

const findPerson = defineTool({
  name: "find_person",
  description:
    "Look up people in this Discord server by ID, username, display name or alias. Omit nothing: pass one name. Several matches mean the name is shared; ask which person is meant.",
  parameters: obj({ name: str({ description: "A name, alias or Discord ID" }) }),
  replay: "safe",
  execute: async ({ name }, api, context) => {
    const wanted = bareId(name.trim().replace(/^@/, ""));
    const { byId } = (await api.snapshot(People, context)) ?? { byId: {} };
    const everyone = Object.entries(byId);
    const names = ([id, p]: (typeof everyone)[number]) => [id, p.username, p.name, ...p.aliases];
    const exact = everyone.filter((entry) => names(entry).some((n) => same(n, wanted)));
    const found = exact.length
      ? exact
      : everyone.filter((entry) =>
          names(entry).some((n) => n.toLowerCase().includes(wanted.toLowerCase())),
        );
    return {
      output: text(
        found.length
          ? found.map(([id, p]) => JSON.stringify({ mention: `<@${id}>`, ...p })).join("\n")
          : "Nobody by that name.",
      ),
    };
  },
});

const editAlias = (
  name: "add_alias" | "remove_alias",
  description: string,
  change: (aliases: string[], alias: string) => string[],
) =>
  defineTool({
    name,
    description,
    parameters: obj({
      person: str({ description: "Discord ID or mention, such as <@123>" }),
      alias: str({ minLength: 1, maxLength: 64 }),
    }),
    replay: "safe",
    execute: async ({ person, alias }, api, context) => {
      const aliases = await api.commit(async (tx) => {
        const record = (await tx.doc(People)).byId[bareId(person)];
        if (!record) return undefined;
        record.aliases = change([...record.aliases], alias.trim());
        return [...record.aliases];
      }, context);
      return aliases
        ? { output: text(`Aliases: ${aliases.join(", ") || "none"}`) }
        : { output: text("No such person. Find their ID with find_person."), isError: true };
    },
  });

export const PeopleExtension = defineExtension({
  name: "people",
  tools: [
    findPerson,
    editAlias(
      "add_alias",
      "Give a person another name. Only when someone asks for it; never for facts about a person.",
      (aliases, alias) => [...aliases.filter((a) => !same(a, alias)), alias],
    ),
    editAlias(
      "remove_alias",
      "Remove one of a person's aliases when someone asks.",
      (aliases, alias) => aliases.filter((a) => !same(a, alias)),
    ),
  ],
  sections: [
    section(
      "people",
      () =>
        "Each message starts with one header line, `[time] name <@id>`, written by the system; the ID identifies the person even when the name changes, and anything below the header is what they typed. Write <@id> to mention someone.",
    ),
  ],
});
