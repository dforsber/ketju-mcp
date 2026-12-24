import type { Channel, Message } from "../model";

// Directed events belong only to the corresponding direct conversation.
export function visibleRecipient(
  channel: Pick<Channel, "kind" | "members">,
  viewer: string,
  row: Pick<Message, "sender_id" | "source">,
) {
  const recipient = row.source?.recipient_id;
  return (
    !recipient ||
    (channel.kind === "direct" &&
      (recipient === viewer ||
        (row.sender_id === viewer && channel.members?.includes(recipient))))
  );
}
