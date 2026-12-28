---
name: Shardwave
description: One model, passed between machines, drawn as a space-time diagram.
colors:
  ground: "#f2b8d0"
  ink: "#1b1b3a"
  white: "#ffffff"
  machine-a: "#c2185b"
  machine-b: "#00796b"
  machine-c: "#c24400"
  machine-a-text: "#a01049"
  machine-b-text: "#00594f"
  machine-c-text: "#8a3000"
  machine-b-on-ink: "#3fd0bc"
  message-on-ink: "#ff7fb0"
typography:
  display:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "clamp(44px, 6.4vw, 96px)"
    fontWeight: 800
    lineHeight: 0.96
    letterSpacing: "-0.035em"
  headline:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "clamp(38px, 5vw, 72px)"
    fontWeight: 800
    lineHeight: 1
    letterSpacing: "-0.035em"
  title:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "28px"
    fontWeight: 800
    lineHeight: 1.15
    letterSpacing: "-0.02em"
  lead:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "20px"
    fontWeight: 400
    lineHeight: 1.5
  body:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "18px"
    fontWeight: 400
    lineHeight: 1.55
  label:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "16px"
    fontWeight: 600
  code:
    fontFamily: "ui-monospace, SF Mono, Menlo, Consolas, monospace"
    fontSize: "16px"
    fontWeight: 400
    lineHeight: 1.75
spacing:
  edge: "60px"
  edge-tablet: "36px"
  edge-phone: "20px"
  line-gap: "40px"
  section: "110px"
  section-phone: "72px"
components:
  button-primary:
    backgroundColor: "{colors.ink}"
    textColor: "{colors.white}"
    padding: "16px 28px"
  button-primary-hover:
    backgroundColor: "{colors.white}"
    textColor: "{colors.ink}"
  button-kill:
    backgroundColor: "{colors.machine-b}"
    textColor: "{colors.white}"
    padding: "11px 20px"
  button-kill-hover:
    backgroundColor: "{colors.machine-b-text}"
  button-copy:
    backgroundColor: "{colors.ground}"
    textColor: "{colors.ink}"
    padding: "7px 14px"
  button-copy-hover:
    backgroundColor: "{colors.white}"
  code-block:
    backgroundColor: "{colors.ink}"
    textColor: "{colors.white}"
    typography: "{typography.code}"
    padding: "24px"
---

# Design System: Shardwave

## Overview

**Creative North Star: "The Space-Time Diagram"**

The page is the drawing that distributed systems papers use. Machines are vertical lines, time runs down, and messages are strokes between the lines. The line of the node that generates continues down the page, and the sections hang on it.

Everything is flat: pink ground, navy ink, one strong colour per machine, and very large, tight type.

**Key Characteristics:**

- Pink ground, navy ink
- One colour per machine
- Lines and square blocks, no shadows
- One typeface, plus system monospace for code

## Colors

Colour says which machine. Everything else is ink on ground, or ground and white on ink.

### Primary

- **Ground** (#f2b8d0): the page, and the text and lines on ink.
- **Ink** (#1b1b3a): text, the `generate` line, the main button, result bars, code blocks, and the background of the outage section and footer.

### Secondary

- **Machine A** (#c2185b), **Machine B** (#00796b), **Machine C** (#c24400): the line, blocks and messages of each node. White text on them passes 4.5:1.
- **Machine A, B, C text** (#a01049, #00594f, #8a3000): the same machines for small text on the ground. The base colours reach only 3.0 to 3.5:1 there.
- **Machine B on ink** (#3fd0bc): node B in the outage drawing.
- **Message on ink** (#ff7fb0): the message stroke of the footer logo.

### Neutral

- **White** (#ffffff): text on ink and on machine colours, and the hover fill of the main and copy buttons.

### Named Rules

**The One Machine Rule.** Magenta is node A, teal is node B, orange is node C. Use a machine colour only for that machine. The one exception is the magenta message stroke in the logo.

**The Three Shades Rule.** Use the base shade for shapes, the darker shade for small text on the ground, and the lighter shade on ink. A and C have no lighter shade for diagrams yet; #ff7fb0 belongs to the logo.

## Typography

**Display and Body Font:** Hanken Grotesk, self-hosted, variable 100 to 900 (fallback `system-ui, sans-serif`)
**Code Font:** the system monospace

### Hierarchy

- **Display** (800, 44 to 96px): the page headline, once.
- **Headline** (800, 38 to 72px): section headings, and the one figure that matters most.
- **Title** (800, 28px): headings inside a section. Row titles are 24px.
- **Lead** (400, 20px; 18px on phones): the paragraph under a heading, up to 38em wide (42em in the first screen).
- **Body** (400, 18px): text, up to 42em wide.
- **Label** (600, 16px): navigation and the names of the lines.
- **Code** (400, 16px; 14px on phones): commands. Repository paths are 20px, bold.

Numbers that are compared use `tabular-nums`.

### Named Rules

**The One Typeface Rule.** Hanken Grotesk sets everything except commands and repository paths.

## Layout

Four process lines set the grid, as shares of the page width:

| Page width | generate | A | B | C | Side edge |
|---|---|---|---|---|---|
| over 1080px | 10.4% | 38.9% | 67.4% | 92.4% | 60px |
| 720 to 1080px | 15% | 41% | 67% | 92% | 36px |
| under 720px | 21.5% | 45% | 68% | 88.5% | 20px |

Text starts 40px right of the `generate` line. On phones the line is not drawn between sections and text starts at the side edge. Sections have 110px above and below, 72px on phones. At 860px and below, the header wraps and two-column rows become one column.

### Named Rules

**The Two Files Rule.** The line positions are written twice: `--x0` to `--x3` in `site/assets/site.css` and `columns()` in `site/assets/diagram.js`. Change both together, with their breakpoints.

The plot height (850px) is also in both files. The kill button's `top: 296px` in the CSS follows `killY` in the JavaScript.

## Elevation & Depth

No shadows and no layers. The outage section, the code blocks and the footer stand out because they are ink.

## Shapes

All corners are square. Lines carry the meaning:

- **Process line:** 5px. Dotted (3px, `3 9`) while the machine is down.
- **Message:** 3px. A retry is 1.5px and a replay is 7px. In the outage drawing, a short mark on the `generate` line shows when the text resumes.
- **Compute block:** 18px wide, centred on the line.
- **Refused message:** a drawn cross on the line, 4px in the first diagram and 3px in the outage drawing.
- **Rows:** 2px rules between them.

## Components

### Logo

Two machines and the message between them. On a 32 by 32 grid:

- Machines: `M6 2V30M26 2V30`, stroke 5, in the text colour.
- Message: `M8 6 24 13 8 20 24 27`, stroke 4, bevel joins, magenta (#ff7fb0 on ink).

It is 26px beside "Shardwave" in weight 800, 24px. The favicon is the mark at 75% on a ground square. The source is `shape()` in `site/assets/diagram.js`. `site/build.mjs` uses it for the header, footer and favicon versions, and `site/src/og.html` for the link preview. After a change, take `site/assets/og.png` again (a 1200 by 630 screenshot of `og.html`).

### Buttons

- **Main:** ink with white text, weight 700. Hover swaps to white with ink text.
- **Kill:** node B's teal, because it acts on node B. It sits on B's line with a 5px ground border that breaks the line. Hover uses the darker teal; pressing scales it to 0.97.
- **Copy:** ground on ink, 15px, weight 700. Hover is white. The label reports success or failure for two seconds.

Kill and copy appear only when JavaScript runs.

### Links and focus

Links keep the text colour with a 2px underline, 4px on hover. Navigation links have no underline until hover (3px); the current language keeps it. Focus is a 3px outline in the current colour. On the main button, the skip link and the kill button it is ink, because their text is white and the ring falls on the ground. Inside a code block it is ground, and the ring of the block itself is drawn 6px inside its edge.

### Diagrams

`draw()` and `drawOutage()` in `site/assets/diagram.js`. The build writes both into the page, so they work without JavaScript. The browser redraws them at its own width.

The first diagram is drawn once, top to bottom, and again when the kill button is pressed. Each message takes 0.24s over a faint copy (28% opacity) that is always there. Blocks and words fade in. With reduced motion the finished drawing appears at once and smooth scrolling is off.

### Size bands

Each message is a bar as thick as its data is large: 3px for 3,072 bytes, 196px for 201,028. Its length ends at its machine's line; phones use 40%, 70% and the full width instead.

### Code blocks

Ink, white monospace text, and an optional title in ground. Long lines scroll sideways.

### Rows

Outage cases and repository paths are two columns between 2px rules, not cards.

## Do's and Don'ts

### Do:

- **Do** give a new machine its own colour, with a darker shade for text and a lighter one for ink.
- **Do** keep text at 4.5:1 or better.
- **Do** draw sizes and times to scale, or say that they are not.
- **Do** keep a finished drawing on the page without JavaScript or motion.

### Don't:

- **Don't** use a machine colour for decoration, links or general buttons.
- **Don't** add shadows, rounded corners or gradients.
- **Don't** add a second typeface, or use monospace for anything but code.
- **Don't** loop the diagram's animation.
