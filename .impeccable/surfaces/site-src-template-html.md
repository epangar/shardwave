---
version: 1
slug: "site-src-template-html"
primary_target: "site/src/template.html"
related_targets: ["site/build.mjs"]
---

# Surface brief: Shardwave landing page

- Scope: `site/`, English at `/`, Brazilian Portuguese at `/pt/`, static, GitHub Pages.
- Mode: Persuade.
- Audience: curious developers (Go, distributed systems, local AI).
- Job: understand in seconds how one model runs over several machines, believe it because of what was measured, then open the code or run the demo.
- Proof: real GPT-2 output, the measured bytes per message, experiments 001 to 003 with their conditions, the real log lines of a recovery.
- Constraints: early and experimental; every number measured on one Mac over loopback and labelled so; the list of what is untested is on the page; no invented users, stars or network benchmarks.
- Answers: audience "curious developers", status "early open-source project", languages English and Portuguese.

## Direction contract

- **THESIS:** The page is a space-time diagram, the drawing distributed systems papers use: machines are lines, time runs down, messages are slanted strokes. It refuses the dark developer page with a network of glowing dots.
- **OWN-WORLD:** Flat pink `#F2B8D0` ground, ink navy `#1B1B3A`, one saturated colour per machine (magenta, teal, orange) used only for that machine; 5 px process lines, 3 px messages, square compute blocks, Hanken Grotesk 800 set very large and tight; no shadows, no rounded cards. The outage section turns the ground navy.
- **STORY:** The visitor sees a token being passed down between machines, kills a worker and watches the text continue, learns what crosses the wire at true proportion, reads what was measured and what was not, copies the commands.
- **FIRST VIEWPORT:** Nav; a two-line 92 px headline across the left two thirds; lede under it and the primary action "Run it" at the right edge on the lede's line; from about 435 px down, four labelled process lines spanning the full width with zigzag messages running past the fold.
- **FORM:** User's choice from the decision page, first in the ordered grounded list, over the assigned relay track; seed:88ce8994670388da. Signature interaction: the "Kill its worker" control on node B's line breaks that line, shows the refused retries, the restart and the replay, and the text goes on unchanged.
- **FINISH:** "unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance"
