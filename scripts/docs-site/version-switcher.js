// The version picker and banner of docs.skilj.dev. The site serves each
// version under /<path>/ and lists them in /versions.json, which
// scripts/docs-site/site.mjs writes:
//   { "latest": "0.5", "versions": [{ "path": "main", "label": "main (unreleased)" }, ...] }
// Without that file (a local build of one version) it does nothing.
(() => {
  const m = /^\/([^/]+)\/(.*)$/.exec(location.pathname);
  if (!m) return;
  const [, current, rest] = m;
  fetch('/versions.json')
    .then((r) => (r.ok ? r.json() : null))
    .then((v) => {
      if (!v || !v.versions.some((x) => x.path === current)) return;
      const select = document.createElement('select');
      select.className = 'version-switcher';
      select.setAttribute('aria-label', 'Documentation version');
      for (const x of v.versions) {
        const o = document.createElement('option');
        o.value = x.path;
        o.textContent = x.label;
        o.selected = x.path === current;
        select.append(o);
      }
      select.addEventListener('change', () => {
        location.href = `/${select.value}/${rest}${location.hash}`;
      });
      document.querySelector('#mdbook-menu-bar .right-buttons')?.prepend(select);

      if (current === v.latest) return;
      const latest = v.versions.find((x) => x.path === v.latest);
      const banner = document.createElement('div');
      banner.className = 'version-banner';
      banner.append(current === 'main'
        ? 'These are the docs of the unreleased main branch. '
        : 'These are the docs of an older release. ');
      if (latest) {
        const a = document.createElement('a');
        a.href = `/latest/${rest}`;
        a.textContent = `Read them for ${latest.label}`;
        banner.append(a, '.');
      }
      document.querySelector('main')?.prepend(banner);
    })
    .catch(() => {});
})();
