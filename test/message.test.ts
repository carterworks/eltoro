import { expect, test } from "vitest";
import { split } from "../src/message.ts";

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
