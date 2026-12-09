// The welcome notice (templates/notice.html): the page under it can't be
// reached until Continue. Continue posts the form's invitation in the
// background, then removes the notice and shows the page's own address
// (without key or invite code), so the page is not reloaded; if that fails
// the form posts as usual and the server sends the browser back.
(() => {
  const gate = document.getElementById('gate');
  const page = document.querySelector('.wrap');
  if (!gate) return;
  if (page) page.inert = true;
  const form = gate.querySelector('form');
  form.querySelector('button').focus();
  form.addEventListener('submit', (e) => {
    e.preventDefault();
    const body = new URLSearchParams(new FormData(form));
    body.delete('next'); // the server answers 204 instead of a redirect
    fetch('/notice', { method: 'POST', body, credentials: 'same-origin' })
      .then((r) => {
        if (!r.ok) throw new Error(r.status);
        gate.remove();
        if (page) page.inert = false;
        history.replaceState(history.state, '', form.elements.next.value);
      })
      .catch(() => form.submit());
  });
})();
