import type { Effect } from "effect";

export interface Person {
  readonly id: string;
  readonly username: string;
  readonly name: string;
}

export interface Heard {
  readonly id: string;
  readonly author: Person;
  readonly text: string;
  readonly sentAt: Date;
  readonly mentions: readonly Person[];
  readonly files: readonly string[];
  readonly replyTo?: { readonly author: Person; readonly text: string };
}

export interface Incoming extends Heard {
  readonly channelId: string;
  readonly addressed: boolean;
  readonly threadStarter?: Effect.Effect<Heard | undefined>;
}

const QUOTE_LENGTH = 300;
const tag = (person: Person) => `${person.name.replace(/[\r\n<>]/g, " ")} <@${person.id}>`;

export const transcribe = (message: Heard, timeZone: string): string => {
  const time = message.sentAt.toLocaleString("sv-SE", {
    timeZone,
    dateStyle: "short",
    timeStyle: "short",
  });
  const others = message.mentions.filter((person) => person.id !== message.author.id);
  const quote = message.replyTo?.text.replace(/\s+/g, " ").slice(0, QUOTE_LENGTH);
  return [
    `[${time}] ${tag(message.author)}`,
    ...(message.replyTo
      ? [`(replying to ${tag(message.replyTo.author)}: ${JSON.stringify(quote)})`]
      : []),
    ...(others.length ? [`(mentions ${others.map(tag).join(", ")})`] : []),
    ...(message.files.length ? [`(attached ${message.files.join(", ")})`] : []),
    message.text,
  ].join("\n");
};

const DISCORD_LIMIT = 2000;

export const split = (text: string): string[] => {
  const parts: string[] = [];
  let rest = text.trim();
  let fence = "";
  while (rest) {
    const room = DISCORD_LIMIT - fence.length - "\n```".length;
    let cut = rest.length;
    if (cut > room) {
      const newline = rest.lastIndexOf("\n", room);
      const space = rest.lastIndexOf(" ", room);
      cut = newline > room / 2 ? newline : space > room / 2 ? space : room;
    }
    const body = fence + rest.slice(0, cut);
    rest = rest.slice(cut).replace(/^[ \n]/, "");
    const fences = body.match(/^```.*$/gm) ?? [];
    const open = fences.length % 2 === 1;
    parts.push(open && rest ? `${body}\n\`\`\`` : body);
    fence = open ? `${fences.at(-1)}\n` : "";
  }
  return parts;
};
