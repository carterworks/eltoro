import { defineExtension } from "@earendil-works/pi-durable";
import { NodeHttpClient } from "@effect/platform-node";
import { Config, Context, Effect, flow, Layer, Redacted, Schedule, Schema } from "effect";
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";
import { tool, ToolError } from "./tool.ts";

const RESULTS = 6;
const PAGE_CHARACTERS = 20_000;

class WebError extends Schema.TaggedError<WebError>()("WebError", { message: Schema.String }) {}

const Results = Schema.Struct({
  results: Schema.Array(
    Schema.Struct({
      url: Schema.String,
      title: Schema.optionalKey(Schema.NullOr(Schema.String)),
      publishedDate: Schema.optionalKey(Schema.NullOr(Schema.String)),
      highlights: Schema.optionalKey(Schema.Array(Schema.String)),
      text: Schema.optionalKey(Schema.String),
    }),
  ),
});
type Result = (typeof Results.Type)["results"][number];

export class Web extends Context.Service<
  Web,
  {
    search(query: string): Effect.Effect<readonly Result[], WebError>;
    read(url: string): Effect.Effect<Result | undefined, WebError>;
  }
>()("eltoro/Web") {
  static readonly layer = Layer.effect(
    Web,
    Effect.gen(function* () {
      const key = yield* Config.Redacted("EXA_API_KEY");
      const address = yield* Config.String("EXA_API").pipe(
        Config.withDefault("https://api.exa.ai"),
      );
      const client = (yield* HttpClient.HttpClient).pipe(
        HttpClient.mapRequest(
          flow(
            HttpClientRequest.prependUrl(address),
            HttpClientRequest.setHeader("x-api-key", Redacted.value(key)),
          ),
        ),
        HttpClient.filterStatusOk,
        HttpClient.retryTransient({ schedule: Schedule.exponential("300 millis"), times: 3 }),
      );
      const ask = (path: string, body: object) =>
        HttpClientRequest.post(path).pipe(
          HttpClientRequest.bodyJsonUnsafe(body),
          client.execute,
          Effect.flatMap(HttpClientResponse.schemaBodyJson(Results)),
          Effect.map(({ results }) => results),
          Effect.timeout("30 seconds"),
          Effect.tapError((error) => Effect.logWarning("Exa request failed", error)),
          Effect.mapError((error) => new WebError({ message: `Exa failed: ${error.message}` })),
        );
      return {
        search: (query) =>
          ask("/search", {
            query,
            type: "auto",
            numResults: RESULTS,
            contents: { highlights: true },
          }),
        read: (url) =>
          ask("/contents", { urls: [url], text: { maxCharacters: PAGE_CHARACTERS } }).pipe(
            Effect.map(([page]) => page),
          ),
      };
    }),
  ).pipe(Layer.provide(NodeHttpClient.layerUndici));
}

const heading = ({ title, url, publishedDate }: Result) =>
  [title || url, url, publishedDate?.slice(0, 10)].filter(Boolean).join("\n");

const search = tool({
  name: "web_search",
  description: "Search the web. Returns pages with the passages that match.",
  parameters: { query: Schema.NonEmptyString },
  repeatable: true,
  run: Effect.fnUntraced(function* ({ query }) {
    const found = yield* (yield* Web).search(query);
    return (
      found
        .map((page) => [heading(page), ...(page.highlights ?? [])].join("\n"))
        .join("\n\n---\n\n") || "Nothing found."
    );
  }),
});

const read = tool({
  name: "web_read",
  description: "Read the text of a public web page.",
  parameters: { url: Schema.NonEmptyString },
  repeatable: true,
  run: Effect.fnUntraced(function* ({ url }) {
    const page = yield* (yield* Web).read(url);
    if (!page?.text) return yield* new ToolError({ message: `Could not read ${url}.` });
    return `${heading(page)}\n\n${page.text}`;
  }),
});

export const web = Effect.gen(function* () {
  return defineExtension({ name: "web", tools: [yield* search, yield* read] });
});
