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
