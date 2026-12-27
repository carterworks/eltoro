import { BACKGROUND_CONTEXT as background } from "@earendil-works/chord/context";
import {
  CompactionTask,
  defineExtension,
  type Harness,
  hook,
  ProviderDoc,
  recordUsage,
} from "@earendil-works/pi-durable";

/** Above this, a conversation is compacted while its prompt is still cached. */
export const COMPACT_ABOVE_TOKENS = 200_000;
/** A run that grows past this waits for the compaction. */
const HARD_LIMIT_TOKENS = 300_000;
const MIN_RESERVE_TOKENS = 16_384;
const MIN_HEAD_START_TOKENS = 32_768;

export const compactionSettings = (contextWindow: number) => {
  const limit = Math.min(HARD_LIMIT_TOKENS, contextWindow - MIN_RESERVE_TOKENS);
  const start = Math.min(COMPACT_ABOVE_TOKENS, limit - MIN_HEAD_START_TOKENS);
  return { reserveTokens: contextWindow - limit, backgroundTokens: limit - start };
};

export const SUMMARISE = `[system] This conversation is about to be shortened. Do not answer it and do not call tools. Write the notes you will continue from: they replace everything above except the last few messages, which you keep word for word.

Cover, in short sections: what each person wanted, by name and <@id>; what was decided and why; work done, with exact paths, links, commands and errors; what is unfinished or promised, to whom; and jokes or context people may refer back to. If there are earlier notes above, carry over what still matters. Leave out anything already settled and done with.`;

/**
 * Asks for the summary at the end of the conversation's own request, which the provider has cached.
 * The built-in request shares no prefix with it, so it pays full price for every token.
 */
export const cachedCompaction = (
  harness: () => Harness,
  report: (read: number, input: number) => void,
) =>
  defineExtension({
    name: "cached-compaction",
    hooks: [
      hook(CompactionTask, {
        beforeCompact: async ({ reason }, api, context) => {
          if (reason === "overflow") return undefined;
          const conversation = await harness().conversation(api.conversationId, context);
          const agent = await api.agent(context);
          const model =
            agent.model && api.models.getModel(agent.model.provider, agent.model.modelId);
          const provider = await api.snapshot(ProviderDoc, api.conversationId, context);
          if (!conversation || !model || !provider) return undefined;
          const { messages } = await conversation.context(context);
          const answer = await api.models.completeSimple(
            model,
            { messages: [...messages, { role: "user", content: SUMMARISE, timestamp: api.now() }] },
            {
              sessionId: provider.sessionId,
              ...(agent.thinkingLevel !== "off" && { reasoning: agent.thinkingLevel }),
              ...(context.abortSignal && { signal: context.abortSignal }),
            },
          );
          const { input, cacheRead, cacheWrite } = answer.usage;
          report(cacheRead, input + cacheRead + cacheWrite);
          await harness().commit(
            (tx) =>
              recordUsage(
                tx,
                api.conversationId,
                "models",
                `${answer.provider}/${answer.model}`,
                answer.usage,
              ),
            background,
          );
          const summary = answer.content
            .flatMap((part) => (part.type === "text" ? [part.text] : []))
            .join("\n")
            .trim();
          const usable =
            answer.stopReason === "stop" && !answer.content.some(({ type }) => type === "toolCall");
          return usable && summary ? { kind: "summary", summary } : undefined;
        },
      }),
    ],
  });
