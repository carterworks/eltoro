import type {
  CheckpointInfo,
  ConversationId,
  EntryId,
  SubmissionId,
} from "@earendil-works/pi-durable";
import { defineDoc } from "@earendil-works/pi-durable";

type PersonRecord = { username: string; name: string; aliases: string[] };
type ChannelRecord = { conversationId: ConversationId; lastAnswer?: EntryId };
export type OwedReply = {
  channelId: string;
  submissionId: SubmissionId;
  addressed: boolean;
};

const DELTAS_PER_CHECKPOINT = 100;
const shared = {
  version: 1,
  scope: "session",
  checkpointWhen: (_: unknown, __: unknown, info: CheckpointInfo) =>
    info.deltasSinceBase >= DELTAS_PER_CHECKPOINT,
} as const;

export const People = defineDoc<{ byId: Record<string, PersonRecord> }>({
  ...shared,
  kind: "eltoro.people",
  initial: () => ({ byId: {} }),
});

export const Channels = defineDoc<{ byId: Record<string, ChannelRecord> }>({
  ...shared,
  kind: "eltoro.channels",
  initial: () => ({ byId: {} }),
});

export const OwedReplies = defineDoc<{ byMessage: Record<string, OwedReply> }>({
  ...shared,
  kind: "eltoro.owed-replies",
  initial: () => ({ byMessage: {} }),
});
