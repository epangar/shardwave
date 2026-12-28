// The space-time diagram of the first screen. The build draws it into the page,
// and the browser draws it again at its own width and when a worker is killed.

// The mark: two machines and the message between them.
export const shape = (lines, message) =>
  `<path d="M6 2V30M26 2V30" stroke="${lines}" stroke-width="5"/>` +
  `<path d="M8 6 24 13 8 20 24 27" stroke="${message}" stroke-width="4" stroke-linejoin="bevel"/>`;

const WORDS = ["the", "capital", "of", "the", "French", "Republic", ",", "and"];
const HEIGHT = 850;
const KILL_LAP = 2; // the control sits at this lap, on the line of node B
const PAIR = 34; // from a message to the next one
const LAP = 3 * PAIR + 10;
const TOP = 22;

// The same positions as --x0 to --x3 in site.css. The media queries there count
// the scrollbar, so the breakpoints here take the width of the window.
const columns = (width, screen) =>
  (screen < 720
    ? [0.215, 0.45, 0.68, 0.885]
    : screen < 1081
      ? [0.15, 0.41, 0.67, 0.92]
      : [0.104, 0.389, 0.674, 0.924]
  ).map((p) => p * width);

const killY = TOP + KILL_LAP * LAP + PAIR + 20;

export function draw(width, killed, notes, screen = width) {
  const x = columns(width, screen);
  const size = screen < 720 ? 2 : screen < 1081 ? 1 : 0; // of the notes, by the room for them
  const ink = [];
  let t = 0;

  const message = (from, to, y, slant, cls = "") => {
    const d = `M${x[from].toFixed(1)} ${y}L${x[to].toFixed(1)} ${y + slant}`;
    const node = `n${Math.max(from, to)}`;
    ink.push(`<path class="ghost ${node} ${cls}" d="${d}"/>`);
    ink.push(`<path class="msg ${node} ${cls}" pathLength="1" style="--t:${t}" d="${d}"/>`);
    t += 95;
  };
  const block = (node, y, height, cls = "") => {
    ink.push(
      `<rect class="block n${node} ${cls}" style="--t:${t}" x="${x[node] - 9}" y="${y}" width="18" height="${height}"/>`,
    );
    t += 30;
  };
  const token = (word, y) => {
    ink.push(
      `<text class="token" style="--t:${t}" x="${x[0] - 16}" y="${y + 5}" text-anchor="end">${word}</text>`,
    );
    t += 60;
  };
  const note = (texts, column, y, cls = "") => {
    const text = texts[size];
    ink.push(`<text class="note ${cls}" style="--t:${t}" x="${x[column] + (size === 2 ? 15 : 24)}" y="${y}">${text}</text>`);
  };
  const pair = (node, y, cls = "", height = 10) => {
    message(0, node, y, 12, cls);
    block(node, y + 10, height);
    message(node, 0, y + 8 + height, 12, cls);
  };

  let y = TOP;
  let word = 0;
  const lap = (cls = "", height = 10) => {
    for (const node of [1, 2, 3]) {
      pair(node, y, cls, height);
      y += PAIR + (height - 10);
    }
    token(WORDS[word++], y);
    y += 10;
  };

  let down = null;
  if (!killed) {
    while (word < 7) lap();
  } else {
    while (word < KILL_LAP) lap();
    pair(1, y);
    y += PAIR;
    const before = ink.splice(0).map((mark) => mark.replace(/--t:\d+/, "--t:-999"));
    ink.push(...before); // already drawn when the worker is killed
    t = 0;
    down = [killY + 6, 0];
    y = killY + 30;
    let gap = 14;
    note(notes.down, 2, y + 12, "strong");
    for (let i = 0; i < 3; i++) {
      pair(1, y, "retry", 4);
      message(0, 2, y + 26, 9, "retry");
      ink.push(
        `<path class="refused" style="--t:${t}" d="M${x[2] - 7} ${y + 30}l14 14m0 -14l-14 14"/>`,
      );
      message(2, 0, y + 39, 9, "retry");
      y += 52 + gap;
      t += gap * 14;
      gap += 14;
    }
    down[1] = y - 2;
    note(notes.up, 2, y + 6, "strong");
    note(notes.replay, 2, y + 28);
    y += 6;
    t += 200;
    lap("replay", 20);
    while (word < 4) lap();
  }

  const end = HEIGHT;
  const lines = x.map((cx, i) => {
    if (i === 2 && down) {
      return (
        `<path class="line n2" d="M${cx} 0V${down[0]}M${cx} ${down[1]}V${end}"/>` +
        `<path class="line n2 dead" d="M${cx} ${down[0]}V${down[1]}"/>`
      );
    }
    return `<path class="line n${i}" d="M${cx} 0V${end}"/>`;
  });
  return `<svg viewBox="0 0 ${width} ${HEIGHT}" height="${HEIGHT}" aria-hidden="true">${lines.join("")}${ink.join("")}</svg>`;
}

// The third measured run in docs/experiments/002-losing-a-stage.md, in seconds
// after the worker was killed.
const REFUSED = [0.01, 0.12, 0.33, 0.75, 1.56, 2.57, 3.58, 4.59];
const BACK = 4.74;
const TEXT = 5.67;

// The outage alone, to scale.
export function drawOutage(width, labels, screen = width) {
  const x = columns(width, screen);
  const from = x[0];
  const to = screen < 1081 ? x[1] : x[2];
  const at = (seconds) => 70 + seconds * 62;
  const height = at(7);
  const path = (cls, d) => `<path class="${cls}" d="${d}"/>`;
  const label = (seconds, [time, text], shift = 0) =>
    `<text class="when" x="${to + 24}" y="${at(seconds) + 6 + shift}"><tspan>${time}</tspan> <tspan class="what">${text}</tspan></text>`;
  return `<svg viewBox="0 0 ${width} ${height}" height="${height}" aria-hidden="true">
    <text class="who n0" x="${from}" y="16">generate</text><text class="who n2" x="${to}" y="16">${labels.node}</text>
    ${path("line n0", `M${from} 30V${height}`)}
    ${path("line n2", `M${to} 30V${at(0)}M${to} ${at(BACK)}V${height}`)}
    ${path("line n2 dead", `M${to} ${at(0)}V${at(BACK)}`)}
    ${REFUSED.map((s) => path("msg n2", `M${from} ${at(s)}H${to}`) + path("refused", `M${to - 6} ${at(s) - 6}l12 12m0 -12l-12 12`)).join("")}
    ${path("line n0", `M${from} ${at(TEXT)}h18`)}${path("leader", `M${from + 26} ${at(TEXT)}H${to + 14}`)}
    ${label(0, labels.killed, -10)}${label(1.56, labels.refused)}${label(BACK, labels.back)}${label(TEXT, labels.text)}
  </svg>`;
}
