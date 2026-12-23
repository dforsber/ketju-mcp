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
  // Named figures bind to normal block IDs. Older clients still render the
  // same items and submit the same channel actions through their default UI.
  const figure = (view: string, block: string) =>
    `<figure data-view="${view}" data-block="${block}"></figure>`;
  const cards: [string, Widget][] = [
    [
      "projects",
      {
        title: "Project radar",
        accent: "blue",
        summary:
          "Two projects on the Friday release path. Which one needs a decision?",
        layout: figure("lanes", "milestones"),
        blocks: [
          {
            type: "tasks",
            id: "milestones",
            title: "Friday dependencies",
            items: [
              { id: "i1", label: "Website copy", detail: "Homepage approved" },
              { id: "i2", label: "Mobile sign-in", detail: "Verify the fix" },
              {
                id: "i3",
                label: "Release decision",
                detail: "Approve rollout",
              },
            ],
          },
        ],
      },
    ],
    [
      "handoff",
      {
        title: "Agent handoff",
        accent: "indigo",
        summary:
          "Review the search announcement before it goes to the pilot teams.",
        layout: figure("handoff", "jobs"),
        blocks: [
          {
            type: "tasks",
            id: "jobs",
            title: "Search opens to pilot teams today.",
            items: [
              { id: "i1", label: "Draft", detail: "Aino" },
              { id: "i2", label: "Check rollout", detail: "Atlas" },
              { id: "i3", label: "Approve", detail: "Mika" },
            ],
          },
        ],
      },
    ],
    [
      "checklist",
      {
        title: "Release checklist",
        accent: "green",
        summary: "Record the evidence for Friday’s release, then sign off.",
        layout: figure("gauge", "release"),
        blocks: [
          tasks(
            "release",
            "Release checks",
            "Approve release notes",
            "Test small phone",
            "Test large phone",
            "Sign off on Friday",
          ),
        ],
      },
    ],
    [
      "pickup",
      {
        title: "Practice pickup",
        accent: "amber",
        summary:
          "Practice moved from Töölö to Pasila. Volunteer for the new pickup.",
        layout: figure("route", "ride"),
        blocks: [
          {
            type: "calendar",
            id: "ride",
            title: "Töölö → Pasila",
            items: [
              {
                id: "driver",
                label: "Pasila rink",
                date: day(1, now),
                detail: "18:30 · East entrance",
              },
            ],
          },
        ],
      },
    ],
    [
      "cabin",
      {
        title: "Cabin packing",
        accent: "teal",
        summary: "See what’s in the car and who has the cabin keys.",
        layout: figure("journey", "pack"),
        blocks: [
          tasks("pack", "Cabin weekend", "Cabin keys", "Groceries", "Sheets"),
        ],
      },
    ],
    [
      "club",
      {
        title: "Club vote",
        accent: "rose",
        summary:
          "Choose a day for the 11:00 game. Coordinate your ride in the family chat.",
        layout: figure("results", "outings"),
        blocks: [poll("outings", "Game day", "Saturday", "Sunday")],
      },
    ],
    [
      "lunch",
      {
        title: "Lunch vote",
        accent: "amber",
        summary: "Vote for each lunch you’d be happy to order.",
        blocks: [
          {
            type: "poll",
            id: "lunch",
            title: "What shall we order?",
            durationMinutes: 15,
            items: [
              { id: "thai", label: "Thai", detail: "Curry and rice" },
              { id: "pizza", label: "Pizza", detail: "Pick your toppings" },
              { id: "soup", label: "Soup", detail: "With fresh bread" },
            ],
          },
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
