import type { ImageContent } from "@earendil-works/pi-ai";
import { fitImage } from "@earendil-works/pi-durable/images/fit";
import { createNodePiImages } from "@earendil-works/pi-durable/images/pi-images/node";
import { imageLimits } from "@earendil-works/pi-durable/tools";
import { Context, Effect, Layer } from "effect";
import { Model } from "./model.ts";

/** Shrinks images to what the model accepts; one it cannot decode comes back as a note. */
export class Images extends Context.Service<
  Images,
  {
    fit(
      bytes: Uint8Array,
      mimeType: string,
    ): Effect.Effect<{ readonly image?: ImageContent; readonly notes: readonly string[] }>;
  }
>()("eltoro/Images") {
  static readonly layer = Layer.effect(
    Images,
    Effect.gen(function* () {
      const { models, ref } = yield* Model;
      const limits = imageLimits(models.getModel(ref.provider, ref.modelId));
      const processor = yield* Effect.promise(() => createNodePiImages());
      return {
        fit: Effect.fn("Images.fit")(function* (bytes, mimeType) {
          const fitted = yield* Effect.promise(() => fitImage(bytes, mimeType, limits, processor));
          return fitted.kind === "fitted"
            ? { image: fitted.image, notes: fitted.notes }
            : { notes: [fitted.note] };
        }),
      };
    }),
  );
}
