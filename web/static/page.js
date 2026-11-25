// Click a row to expand it under the row, again to close it. Links keep
// their own clicks; "+N more" shows a sighting's hidden posts and edits.
document.addEventListener("click", ev => {
  const more = ev.target.closest("button.more");
  if (more) {
    more.closest(".sg").classList.add("all");
    return;
  }
  if (ev.target.closest("a")) return;
  const tr = ev.target.closest("tr.ev");
  if (!tr) return;
  const next = tr.nextElementSibling;
  if (next && next.classList.contains("detail")) {
    next.remove();
    return;
  }
  htmx.ajax("GET", "/event/" + encodeURIComponent(tr.dataset.id), { target: tr, swap: "afterend" });
});

// /#<event id> (the newspaper's Table link) opens that event's row. A row
// the filter does not show is left alone.
document.addEventListener("DOMContentLoaded", () => {
  const id = decodeURIComponent(location.hash.slice(1));
  const tr = id && document.querySelector(`tr.ev[data-id="${CSS.escape(id)}"]`);
  if (!tr) return;
  htmx.ajax("GET", "/event/" + encodeURIComponent(id), { target: tr, swap: "afterend" });
  tr.scrollIntoView({ block: "start" });
});

// When a lost update stream reconnects, reload: the server keeps no backlog,
// so the page missed whatever changed meanwhile.
let connected = false;
document.addEventListener("htmx:sseOpen", () => {
  if (connected) location.reload();
  connected = true;
});

// Pointing at a bar with data-tip shows its text in the panel's label;
// leaving it puts the label back. On document, so it survives panel swaps.
document.addEventListener("mouseover", ev => {
  const bar = ev.target.closest("[data-tip]");
  const k = ev.target.closest(".pn")?.querySelector(".k");
  if (!k) return;
  k.dataset.label ??= k.textContent;
  k.textContent = bar ? bar.dataset.tip : k.dataset.label;
});
document.addEventListener("mouseout", ev => {
  if (ev.relatedTarget?.closest?.(".pn") === ev.target.closest(".pn")) return;
  const k = ev.target.closest(".pn")?.querySelector(".k");
  if (k && k.dataset.label) k.textContent = k.dataset.label;
});

// An element with data-qtip shows it in a small box by the pointer. One
// box for the page, on document, so it survives strip and panel swaps.
// The tips switch: on unless this browser turned them off.
let tipsOn = true;
try { tipsOn = localStorage.getItem("tips") !== "off"; } catch {}
const showTips = () => {
  document.documentElement.classList.toggle("notips", !tipsOn);
  const b = document.querySelector("button.tips");
  if (b) b.textContent = tipsOn ? "tips on" : "tips off";
};
document.addEventListener("DOMContentLoaded", showTips);
document.addEventListener("click", ev => {
  if (!ev.target.closest("button.tips")) return;
  tipsOn = !tipsOn;
  try { localStorage.setItem("tips", tipsOn ? "on" : "off"); } catch {}
  qtip.hidden = true;
  showTips();
});

const qtip = document.createElement("div");
qtip.className = "qtip";
qtip.hidden = true;
document.addEventListener("DOMContentLoaded", () => document.body.append(qtip));
document.addEventListener("mouseover", ev => {
  const el = tipsOn && ev.target.closest("[data-qtip]");
  qtip.hidden = !el;
  if (el) qtip.textContent = el.dataset.qtip;
});
document.addEventListener("mousemove", ev => {
  if (qtip.hidden) return;
  const x = Math.min(ev.clientX + 12, innerWidth - qtip.offsetWidth - 8);
  qtip.style.left = x + "px";
  qtip.style.top = ev.clientY + 16 + "px";
});
document.addEventListener("mouseout", ev => { if (!ev.relatedTarget) qtip.hidden = true; });
