import type { Channel, Person } from "./model";
export type ChannelRole = "admin" | "writer" | "reader";
export type Invitation = {
  id: string;
  channelId: string;
  channelName: string;
  recipient: string;
  role: ChannelRole;
  expiresAt: number;
};
export type WorkspaceSnapshot = {
  profile?: import("./directory/profile").WorkspaceProfile;
  profileRevision?: string;
  revision: number;
  /** Directory operations are suspended until the snapshot completes. */
  readmitting?: boolean;
  headless?: boolean;
  /** Keep existing readers during directory replacement. Only independently
   * authorized public channels may remain visible in channels. */
  directoryOnly?: boolean;
  /** Changes even when a fresh admission covers an identical view. */
  admission?: number;
  channels: Channel[];
  directory: Channel[];
  profilesPending?: boolean;
  people: Person[];
  invitations: Invitation[];
  /** Selected tenant role, including custom roles. Never use as an action grant. */
  workspaceRole: string;
  creatorAccessVersion?: string;
  createChannels?: readonly ("public" | "private")[];
  provisioningUnavailable?: boolean;
};
export type WorkspaceAction =
  | {
      type: "status";
      status: string;
      presence: "active" | "away" | "busy" | "offline";
    }
  | {
      type: "create";
      name: string;
      description: string;
      visibility: "public" | "private";
    }
  | { type: "join"; channelId: string }
  | { type: "leave"; channelId: string }
  | {
      type: "invite";
      channelId: string;
      recipient: string;
      role: "reader" | "writer";
    }
  | { type: "accept" | "decline"; inviteId: string }
  | {
      type: "role";
      channelId: string;
      personId: string;
      role: ChannelRole | "remove";
    };
export type ManagedRole = {
  readonly purpose?: "reader" | "writer" | "manager" | "creator";
  readonly id: string;
  readonly name: string;
  apply(action: "invite" | "remove", recipient: string): Promise<void | string>;
};
export type DirectoryChange =
  | { operation: "put"; name: string; description: string }
  | { operation: "delete" };
export interface WorkspaceService {
  readonly welcome?: boolean;
  saveMemberProfile?(name: string, handle: string): Promise<void>;
  inviteMember?(recipient: string): Promise<string>;
  agentInvites?: {
    channels: readonly {
      id: string;
      name: string;
      read: boolean;
      write: boolean;
    }[];
    issue: (
      recipient: string,
      targets: readonly import("./account/workspace-role").AgentGrant[],
    ) => Promise<string>;
  };
  publicScope?: import("./directory/events").DirectoryScope & {
    origin: string;
  };
  saveProfile?(
    profile: import("./directory/profile").WorkspaceProfile,
    expected?: string,
  ): Promise<void>;
  startDirect?(peer: string): Promise<string>;
  changeDirectory?(target: Channel, change: DirectoryChange): Promise<void>;
  creatorRoles?(signal: AbortSignal): Promise<ManagedRole[]>;
  channelRoles?(channelId: string, signal: AbortSignal): Promise<ManagedRole[]>;
  searchPeople?(
    search: string,
    after: string | undefined,
    signal: AbortSignal,
  ): Promise<{ items: Person[]; nextAfter: string | null }>;
  snapshot(): Promise<WorkspaceSnapshot>;
  perform(action: WorkspaceAction): Promise<WorkspaceSnapshot>;
  subscribe(listener: (snapshot: WorkspaceSnapshot) => void): () => void;
}
