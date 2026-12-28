// Builds the landing page into site/dist: one template, one strings file per language.
// No dependencies: run `node site/build.mjs`.
import { cpSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { draw, drawOutage, shape } from "./assets/diagram.js";

const here = dirname(fileURLToPath(import.meta.url));
const dist = join(here, "dist");
const template = readFileSync(join(here, "src/template.html"), "utf8");

const mark = (size) =>
  `<svg class="mark" width="${size}" height="${size}" viewBox="0 0 32 32" fill="none" aria-hidden="true">${shape("currentColor", "var(--message)")}</svg>`;
const favicon = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32" fill="none"><rect width="32" height="32" fill="#F2B8D0"/><g transform="translate(4 4) scale(.75)">${shape("#1B1B3A", "#C2185B")}</g></svg>`;

const escape = (s) => s.replace(/&/g, "&amp;").replace(/"/g, "&quot;").replace(/</g, "&lt;");

function render(lang) {
  const strings = JSON.parse(readFileSync(join(here, `src/${lang}.json`), "utf8"));
  const { notes, outage, ...text } = strings;
  const need = (key, texts, count) => {
    const full = Array.isArray(texts) && texts.length === count && texts.every((s) => typeof s === "string" && s.trim());
    if (!full) throw new Error(`site/src/${lang}.json has no "${key}"`);
  };
  for (const key of ["down", "up", "replay"]) need(`notes.${key}`, notes?.[key], 3);
  need("outage.node", [outage?.node], 1);
  for (const key of ["killed", "refused", "back", "text"]) need(`outage.${key}`, outage?.[key], 2);
  const values = {
    ...text,
    repo: "https://github.com/rrambul/shardwave",
    markNav: mark(26),
    markFoot: mark(26),
    notes: escape(JSON.stringify(notes)),
    diagram: draw(1440, false, notes),
    outageLabels: escape(JSON.stringify(outage)),
    outage: drawOutage(1440, outage),
  };
  const used = new Set();
  const out = template.replace(/\{\{(\w+)\}\}/g, (_, key) => {
    if (!(key in values)) throw new Error(`site/src/${lang}.json has no "${key}"`);
    used.add(key);
    return values[key];
  });
  const unused = Object.keys(text).filter((k) => !used.has(k));
  if (unused.length) throw new Error(`site/src/${lang}.json: unused ${unused.join(", ")}`);
  return out;
}

rmSync(dist, { recursive: true, force: true });
mkdirSync(join(dist, "pt"), { recursive: true });
cpSync(join(here, "assets"), join(dist, "assets"), { recursive: true });
writeFileSync(join(dist, "assets/favicon.svg"), favicon);
writeFileSync(join(dist, "index.html"), render("en"));
writeFileSync(join(dist, "pt/index.html"), render("pt"));
writeFileSync(join(dist, ".nojekyll"), "");
console.log("site/dist built");
