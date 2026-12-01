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
      bar.firstElementChild.textContent = (n === 1 ? "1 new story" : n + " new stories") + " since " + front.dataset.clock;
    } catch {} // the server restarting: asked again in a minute
  };
  setInterval(check, 60_000);
  document.addEventListener("visibilitychange", check);
  addEventListener("pageshow", check); // also on coming back from a story
}

// A story's page: the arrow keys turn the page, Escape goes back to the
// front page, where the reader left it: the same edition, not a new one.
// Turning the page replaces the story in the history, so the front page
// stays one step back. "fromFront" remembers that the reader came from it;
// history.length is 1 in a tab opened on a story.
const home = document.getElementById("home");
if (home) {
  const fronts = location.origin + "/front";
  const ref = document.referrer;
  if (ref === fronts || ref.startsWith(fronts + "?") || ref === location.origin + "/") sessionStorage.setItem("fromFront", "1");
  else if (!ref.startsWith(fronts + "/")) sessionStorage.removeItem("fromFront");
  const plain = ev => !(ev.metaKey || ev.ctrlKey || ev.shiftKey);
  home.addEventListener("click", ev => {
    if (plain(ev) && sessionStorage.getItem("fromFront") && history.length > 1) {
      ev.preventDefault();
      history.back();
    }
  });
  for (const id of ["prev", "next"]) {
    const a = document.getElementById(id);
    a?.addEventListener("click", ev => {
      if (!plain(ev)) return;
      ev.preventDefault();
      location.replace(a.href);
    });
  }
  document.addEventListener("keydown", ev => {
    if (ev.metaKey || ev.ctrlKey || ev.altKey) return;
    const id = { Escape: "home", ArrowLeft: "prev", ArrowRight: "next" }[ev.key];
    if (id) document.getElementById(id)?.click();
  });
}
