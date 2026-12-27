import type { ImageContent } from "@earendil-works/pi-ai";
import { Context, Effect, Layer } from "effect";
import { Hands } from "./hands/client.ts";
import { Images } from "./images.ts";
import type { Heard } from "./message.ts";

const DOWNLOAD_TIMEOUT = "60 seconds";

/** Copies what people attach onto the machine, where the agent can open it. */
export class Attachments extends Context.Service<
  Attachments,
  {
    save(message: Heard): Effect.Effect<{
      readonly notes: readonly string[];
      readonly images: readonly ImageContent[];
    }>;
  }
>()("eltoro/Attachments") {
  static readonly layer = Layer.effect(
    Attachments,
    Effect.gen(function* () {
      const hands = yield* Hands;
      const images = yield* Images;
      const saveOne = Effect.fn("Attachments.saveOne")(function* (
        folder: string,
        file: Heard["files"][number],
        index: number,
      ) {
        const path = yield* hands.Download({
          url: file.url,
          folder,
          name: `${index + 1}-${file.name}`,
        });
        const contents = file.contentType?.startsWith("image/")
          ? yield* hands
              .Read({ path, fromLine: 1, lines: 1 })
              .pipe(Effect.orElseSucceed(() => undefined))
          : undefined;
        if (contents?._tag !== "Image") return { notes: [path] };
        const { image, notes } = yield* images.fit(contents.bytes, contents.mimeType);
        return { notes: [[path, ...notes].join(" ")], image };
      }, Effect.timeout(DOWNLOAD_TIMEOUT));
      return {
        save: Effect.fn("Attachments.save")(function* (message) {
          const saved = yield* Effect.forEach(
            message.files,
            (file, index) =>
              saveOne(message.id, file, index).pipe(
                Effect.catch((error) =>
                  Effect.as(Effect.logWarning("attachment not saved", error), {
                    notes: [`${file.name}, which could not be saved`],
                    image: undefined,
                  }),
                ),
              ),
            { concurrency: 4 },
          );
          return {
            notes: saved.flatMap(({ notes }) => notes),
            images: saved.flatMap(({ image }) => (image ? [image] : [])),
          };
        }),
      };
    }),
  );
}
