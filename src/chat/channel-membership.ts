import type { ChatClient } from "../client";

export type MembershipChange = { member_id: string; action: "joined" | "left" };

/** Only compare two complete channel rosters under the same live admission.
 * A workspace directory, local subscription or transport reconnect is not a join.
 * An undefined change retires pending notices across an authorization boundary. */
export function watchChannelMembers(
  client: Pick<ChatClient, "subscribe" | "getSnapshot">,
  channel: string,
  notify: (changes?: readonly MembershipChange[]) => void,
) {
  const getRoster = (snapshot: ReturnType<typeof client.getSnapshot>) => {
    const view = snapshot.channels[channel];
    return snapshot.workspace &&
      !snapshot.workspace.readmitting &&
      view?.joined &&
      view.status === "live" &&
      view.channel.kind !== "direct"
      ? view.channel.members
      : undefined;
  };
  const initial = client.getSnapshot();
  let members = getRoster(initial),
    admission = initial.workspace?.admission;
  return client.subscribe(() => {
    const snapshot = client.getSnapshot();
    const next = getRoster(snapshot),
      epoch = snapshot.workspace?.admission;
    if (members === next && admission === epoch) return;
    const before = members,
      sameAdmission = epoch === admission;
    members = next;
    admission = epoch;
    if (!before || !next || !sameAdmission) {
      notify();
      return;
    }
    const oldIds = new Set(before),
      newIds = new Set(next);
    const changes: MembershipChange[] = [];
    for (const id of newIds)
      if (!oldIds.has(id)) changes.push({ member_id: id, action: "joined" });
    for (const id of oldIds)
      if (!newIds.has(id)) changes.push({ member_id: id, action: "left" });
    if (changes.length) notify(changes);
  });
}
