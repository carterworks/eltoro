import { expect, test } from "vitest";
import { finishedParagraphs, paragraphs, split } from "../src/message.ts";

test("splits long replies within Discord's limit and keeps code blocks closed", () => {
  const code = Array.from({ length: 300 }, (_, i) => `line ${i} of the program`).join("\n");
  const parts = split(`Here:\n\`\`\`ts\n${code}\n\`\`\`\nDone.`);
  expect(parts.length).toBeGreaterThan(2);
  for (const part of parts) {
    expect(part.length).toBeLessThanOrEqual(2000);
    expect((part.match(/^```/gm) ?? []).length % 2).toBe(0);
  }
  const kept = parts.join("\n").match(/line \d+ of the program/g);
  expect(kept).toHaveLength(300);
  expect(split("x".repeat(4100)).join("")).toBe("x".repeat(4100));
  expect(split("  ")).toEqual([]);
});

test("posts paragraphs early only as they stay in the finished text", () => {
  const text =
    "hi\n\nthe list:\n\n1. milk\n\n2. eggs\n\n- hay\n\n12 cows\n\n## how\n\nrun this\n\n```sh\na\n\nb\n```\n \n**note:**\n\nmoo\n\nbye";
  const posts = paragraphs(text);
  expect(posts).toEqual([
    "hi",
    "the list:\n\n1. milk\n\n2. eggs\n\n- hay",
    "12 cows",
    "## how\n\nrun this",
    "```sh\na\n\nb\n```",
    "**note:**\n\nmoo",
    "bye",
  ]);
  for (let end = 0; end <= text.length; end++) {
    const early = finishedParagraphs(text.slice(0, end));
    expect(early).toEqual(posts.slice(0, early.length));
  }
  expect(finishedParagraphs(text)).toEqual(posts.slice(0, -2));
});
