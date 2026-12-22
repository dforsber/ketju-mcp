import { widgetDefinition, type Widget, type Block } from "./protocol";
const entries = (...labels: string[]) =>
  labels.map((label, i) => ({ id: "i" + (i + 1), label }));
const tasks = (id: string, title: string, ...labels: string[]): Block => ({
  id,
  title,
  type: "tasks",
  items: entries(...labels),
});
const poll = (id: string, title: string, ...labels: string[]): Block => ({
  id,
  title,
  type: "poll",
  items: entries(...labels),
});
function day(offset: number, now: Date) {
  const date = new Date(
    Date.UTC(
      now.getUTCFullYear(),
      now.getUTCMonth(),
      now.getUTCDate() + offset,
    ),
  );
  return date.toISOString().slice(0, 10);
}
export function widgetGallery(now = new Date()) {
  const calendar: Block = {
    id: "dates",
    title: "Upcoming events",
    type: "calendar",
    items: [
      {
        id: "practice",
        label: "Evening practice",
        date: day(1, now),
        detail: "17:30 · East entrance",
      },
      {
        id: "meet",
        label: "Weekend match",
        date: day(4, now),
        detail: "10:00 · Clubhouse",
      },
    ],
  };
  const places: Block = {
    id: "places",
    title: "Meeting points",
    type: "map",
    items: [
      { id: "station", label: "Central station", point: [60.1719, 24.9414] },
      { id: "library", label: "Oodi library", point: [60.1742, 24.9382] },
      { id: "square", label: "Market Square", point: [60.1671, 24.9525] },
    ],
  };
  const cards: [string, Widget][] = [
    [
      "projects",
      {
        title: "Project radar",
        accent: "blue",
        layout:
          '<p><strong>Release desk</strong> · <output data-count="decision/i1"></output> ready to ship</p><button data-action="decision/i1">Ready to ship</button>',
        summary: "Track the release and agree on the next decision.",
        blocks: [
          tasks(
            "milestones",
            "Milestones",
            "Homepage copy ready",
            "Mobile sign-in verified",
            "Release approved",
          ),
          poll(
            "decision",
            "Release decision",
            "Ship today",
            "Hold for the mobile fix",
          ),
        ],
      },
    ],
    [
      "handoff",
      {
        title: "Agent handoff",
        accent: "indigo",
        summary: "Claim a step and show who owns it.",
        blocks: [
          tasks(
            "jobs",
            "Hand off work",
            "Investigate the alert",
            "Review the fix",
            "Verify the rollout",
          ),
        ],
      },
    ],
    [
      "checklist",
      {
        title: "Release checklist",
        accent: "green",
        blocks: [
          tasks(
            "release",
            "Ready to ship",
            "Approve release notes",
            "Test both phone sizes",
            "Approve rollout",
          ),
        ],
      },
    ],
    [
      "pickup",
      {
        title: "Practice pickup",
        accent: "amber",
        summary: "Choose an event to volunteer for a ride.",
        blocks: [calendar, places],
      },
    ],
    [
      "cabin",
      {
        title: "Cabin packing",
        accent: "teal",
        blocks: [
          tasks(
            "pack",
            "I’ll bring it",
            "Keys",
            "Groceries",
            "Sleeping bags",
            "First aid kit",
          ),
        ],
      },
    ],
    [
      "club",
      {
        title: "Club vote",
        accent: "rose",
        summary:
          "Vote on any entry. Results and participating voters update together.",
        blocks: [
          poll(
            "outings",
            "Next club outing",
            "Climbing",
            "Kayaking",
            "Board games",
          ),
        ],
      },
    ],
    [
      "audio",
      {
        title: "Listening room",
        accent: "indigo",
        blocks: [
          {
            id: "tracks",
            title: "Rank the playlist",
            type: "audio",
            items: [
              {
                id: "arpeggio",
                label: "Evening arpeggio",
                media: "sample:audio",
              },
              {
                id: "morning",
                label: "Morning variation",
                media: "sample:audio-2",
              },
            ],
          },
        ],
      },
    ],
    [
      "video",
      {
        title: "Screening room",
        accent: "amber",
        blocks: [
          {
            id: "clips",
            title: "Rank the clips",
            type: "video",
            items: [
              { id: "orbit", label: "Orbit study", media: "sample:video" },
              { id: "violet", label: "Violet orbit", media: "sample:video-2" },
            ],
          },
        ],
      },
    ],
    [
      "map",
      {
        title: "Meet in Helsinki",
        accent: "teal",
        summary: "Share a meeting point with this channel when you choose.",
        blocks: [places],
      },
    ],
    [
      "images",
      {
        title: "Image carousel",
        accent: "rose",
        blocks: [
          {
            id: "slides",
            title: "Choose a favorite",
            type: "image",
            items: [
              { id: "orbit", label: "Orbital study", media: "sample:image" },
              {
                id: "violet",
                label: "Violet orbital study",
                media: "sample:image-2",
              },
            ],
          },
        ],
      },
    ],
    [
      "calendar",
      { title: "Team calendar", accent: "blue", blocks: [calendar] },
    ],
    [
      "game",
      {
        title: "Three in a row",
        accent: "rose",
        summary:
          "Two participants take turns. The first to line up three marks wins.",
        blocks: [
          {
            id: "grid",
            title: "Play a round",
            type: "game",
            items: entries(
              "A1",
              "B1",
              "C1",
              "A2",
              "B2",
              "C2",
              "A3",
              "B3",
              "C3",
            ),
          },
        ],
      },
    ],
  ];
  return Object.fromEntries(
    cards.map(([id, spec]) => [id, widgetDefinition.parse(spec)]),
  );
}
