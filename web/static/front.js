// The front page asks every minute for the stories there are now, and offers
// a reload when some are not on it.
const front = document.getElementById("front");
if (front) {
  const have = new Set(front.dataset.ids.split(" "));
  const bar = document.getElementById("edition");
  const check = async () => {
    if (document.hidden) return;
    try {
      const r = await fetch("/front/edition");
      if (!r.ok) return;
      const n = (await r.text()).split(" ").filter(id => id && !have.has(id)).length;
      bar.hidden = n === 0;
      bar.firstElementChild.textContent = n === 1 ? "1 new story." : n + " new stories.";
    } catch {} // the server restarting: asked again in a minute
  };
  setInterval(check, 60_000);
  document.addEventListener("visibilitychange", check);
}

// A story's page: the arrow keys turn the page, Escape goes back to the
// front page, where the reader left it.
const home = document.getElementById("home");
if (home) {
  home.addEventListener("click", ev => {
    if (ev.metaKey || ev.ctrlKey || ev.shiftKey) return;
    if (document.referrer === location.origin + "/front") {
      ev.preventDefault();
      history.back();
    }
  });
  document.addEventListener("keydown", ev => {
    if (ev.metaKey || ev.ctrlKey || ev.altKey) return;
    const id = { Escape: "home", ArrowLeft: "prev", ArrowRight: "next" }[ev.key];
    if (id) document.getElementById(id)?.click();
  });
}
