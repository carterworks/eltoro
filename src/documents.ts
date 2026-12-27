import type {
  CheckpointInfo,
  ConversationId,
  EntryId,
  SubmissionId,
} from "@earendil-works/pi-durable";
import { defineDoc } from "@earendil-works/pi-durable";

type PersonRecord = { username: string; name: string; aliases: string[] };
type ChannelRecord = {
  conversationId: ConversationId;
  lastAnswer?: EntryId;
  /** The newest message its session holds; whatever came after it was missed. */
  lastHeard?: string;
};
export type OwedReply = {
  channelId: string;
  submissionId: SubmissionId;
  addressed: boolean;
  /** Absent for a scheduled task, which answers no message. */
  replyTo?: string;
};
export type ScheduleRecord = {
  channelId: string;
  prompt: string;
  when: { cron: string } | { at: string };
  nextAt: number;
  paused: boolean;
  createdBy: string;
  changedBy?: string;
  /** The tool call that made it, so that running the call again finds it. */
  madeBy: string;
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

export const Channels = defineDoc<{ since?: string; byId: Record<string, ChannelRecord> }>({
  ...shared,
  kind: "eltoro.channels",
  initial: () => ({ byId: {} }),
});

export const OwedReplies = defineDoc<{ byKey: Record<string, OwedReply> }>({
  ...shared,
  kind: "eltoro.owed-replies",
  initial: () => ({ byKey: {} }),
});

export const Schedules = defineDoc<{ lastId: number; byId: Record<string, ScheduleRecord> }>({
  ...shared,
  kind: "eltoro.schedules",
  initial: () => ({ lastId: 0, byId: {} }),
});
