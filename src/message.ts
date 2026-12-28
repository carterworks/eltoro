import { DateTime, type Effect } from "effect";

export interface Person {
  readonly id: string;
  readonly username: string;
  readonly name: string;
  /** False when Discord left out the server nickname, so `name` may not be what people see. */
  readonly nameIsCurrent: boolean;
}

export interface Heard {
  readonly id: string;
  readonly author: Person;
  readonly text: string;
  readonly sentAt: DateTime.Utc;
  readonly mentions: readonly Person[];
  readonly files: readonly {
    readonly name: string;
    readonly url: string;
    readonly contentType: string | undefined;
  }[];
  readonly replyTo?: { readonly author: Person; readonly text: string };
}

export interface Incoming extends Heard {
  readonly channelId: string;
  readonly addressed: boolean;
  readonly threadStarter: Effect.Effect<Heard | undefined>;
}

export const peopleIn = ({ author, mentions, replyTo }: Heard): readonly Person[] => [
  author,
  ...mentions,
  ...(replyTo ? [replyTo.author] : []),
];

const QUOTE_LENGTH = 300;
const tag = (person: Person) => `${person.name.replace(/[\r\n<>]/g, " ")} <@${person.id}>`;

export const transcribe = (
  message: Heard,
  timeZone: DateTime.TimeZone,
  attached: readonly string[],
): string => {
  const time = DateTime.setZone(message.sentAt, timeZone).pipe(
    DateTime.format({ locale: "sv-SE", dateStyle: "short", timeStyle: "short" }),
  );
  const others = message.mentions.filter((person) => person.id !== message.author.id);
  const quote = message.replyTo?.text.replace(/\s+/g, " ").slice(0, QUOTE_LENGTH);
  return [
    `[${time}] ${tag(message.author)} (message ${message.id})`,
    ...(message.replyTo
      ? [`(replying to ${tag(message.replyTo.author)}: ${JSON.stringify(quote)})`]
      : []),
    ...(others.length ? [`(mentions ${others.map(tag).join(", ")})`] : []),
    ...(attached.length ? [`(attached ${attached.join(", ")})`] : []),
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

const CONTINUES = /^(\s|[-*+•>] |\d+[.)] )/;
/** The posts a text makes: its paragraphs, with code, lists and what introduces them kept whole. */
export const paragraphs = (text: string): string[] => {
  const posts: string[] = [];
  let open = false;
  for (const block of text.split(/\n(?:[ \t]*\n)+/)) {
    if (!block.trim()) continue;
    const last = posts.at(-1);
    const joins =
      last !== undefined && (open || /(^#[^\n]*|:\**)$/.test(last) || CONTINUES.test(block));
    if (joins) posts[posts.length - 1] = `${last}\n\n${block}`;
    else posts.push(block);
    if ((block.match(/^\s*```/gm) ?? []).length % 2 === 1) open = !open;
  }
  return posts;
};

/** Shorter, the newest block may yet turn out to be a list item, such as `1` before `1. milk`. */
const TELLING_LENGTH = 6;

/** Those posts of a text still being written that nothing written later can change. */
export const finishedParagraphs = (partial: string): string[] => {
  const posts = paragraphs(partial);
  return posts.slice(0, (posts.at(-1) ?? "").length < TELLING_LENGTH ? -2 : -1);
};
