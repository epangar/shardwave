import { draw, drawOutage } from "./diagram.js";

const calm = matchMedia("(prefers-reduced-motion: reduce)");
const diagram = document.querySelector("[data-diagram]");
const button = document.querySelector("[data-kill]");
const caption = document.querySelector("[data-caption]");
const notes = JSON.parse(diagram.dataset.notes);
const outage = document.querySelector("[data-outage]");
const labels = JSON.parse(outage.dataset.labels);
let killed = false;
let width = 0;

function render(play) {
  width = diagram.clientWidth;
  diagram.innerHTML = draw(width, killed, notes, innerWidth);
  diagram.classList.toggle("play", play && !calm.matches);
}

button.hidden = false;
button.addEventListener("click", () => {
  killed = !killed;
  button.textContent = killed ? button.dataset.again : button.dataset.kill;
  caption.textContent = killed ? caption.dataset.killed : caption.dataset.normal;
  render(true);
});
new ResizeObserver(() => {
  if (diagram.clientWidth === width) return;
  render(false);
  outage.innerHTML = drawOutage(width, labels, innerWidth);
}).observe(diagram);
render(true);
outage.innerHTML = drawOutage(width, labels, innerWidth);

const status = document.querySelector("[data-copy-status]");
let statusTimer; // shared, like the status text
for (const copy of document.querySelectorAll("[data-copy]")) {
  copy.hidden = false;
  let labelTimer;
  copy.addEventListener("click", async () => {
    let said = copy.dataset.done;
    try {
      await navigator.clipboard.writeText(copy.parentElement.querySelector("code").textContent.trim());
    } catch {
      said = copy.dataset.failed;
    }
    copy.textContent = said;
    status.textContent = said;
    clearTimeout(labelTimer);
    clearTimeout(statusTimer);
    labelTimer = setTimeout(() => (copy.textContent = copy.dataset.label), 2000);
    statusTimer = setTimeout(() => (status.textContent = ""), 2000);
  });
}
