import type { SnapshotConsumerOptions } from "boilstream-consumer";
import { type Channel, type Message, type Person } from "./model";

export type Connection = {
  typed?: {
    typingEvents?: boolean;
    liveOnly?: boolean;
    /** Optional ingest preparation for the foreground composer only. */
    prepareSend?(id: string, signal: AbortSignal): Promise<void>;
    messageMutationWindowMs?: number;
    history?(channel: Channel): import("./chat/history").HistoryStore;
    scope(channel: Channel): import("./chat/schema").TopicScope;
    sendEvents(
      channel: Channel,
      events: readonly import("./chat/schema").ChatEvent[],
      signal: AbortSignal,
    ): Promise<boolean>;
    sendEvent(
      channel: Channel,
      event: import("./chat/schema").ChatEvent,
      signal: AbortSignal,
    ): Promise<boolean>;
  };
  previewResource?: (
    url: string,
    kind: "html" | "image",
  ) => Promise<import("./previews/metadata").PreviewResource>;
  actions?: import("./reactions").MessageService;
  initialReactions?: import("./reactions").ReactionSnapshot;
  initialWorkspace?: import("./workspace").WorkspaceSnapshot;
  workspace?: import("./workspace").WorkspaceService;
  channels: Channel[];
  person: Person;
  profiles?: Person[];
  outbox?: import("./chat/outbox").Outbox;
  draftOnly?: boolean;
  readPositions?: ReturnType<
    typeof import("./account/read-positions").readPositions
  >;
  mode?: "mock" | "staging";
  environment: string;
  configured: boolean;
  localOnly?: boolean;
  close?(): void;
  stream(channel: Channel): {
    url: string;
    options: import("./stream/history").Access &
      Pick<SnapshotConsumerOptions, "onTransportLost">;
  };
  send(
    channel: Channel,
    row: Message,
    signal: AbortSignal,
    attachments?: readonly import("./chat/schema").Attachment[],
  ): Promise<boolean>;
};
