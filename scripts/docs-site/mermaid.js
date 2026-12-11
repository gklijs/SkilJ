// Draws the ```mermaid blocks of docs.skilj.dev, which mdBook leaves as
// <pre><code class="language-mermaid">. Mermaid (5.7 MB) is fetched only on
// a page that has one, from jsDelivr, pinned and checked against its hash;
// if it doesn't load, the block stays readable as code.
//
// To upgrade: set MERMAID to the new version and INTEGRITY to the output of
//   npm pack mermaid@<version> && tar xzf mermaid-<version>.tgz &&
//   echo "sha384-$(openssl dgst -sha384 -binary package/dist/mermaid.min.js | base64 -w0)"
(() => {
  const MERMAID = '12.4.1';
  const INTEGRITY = 'sha384-z0cuOi4jvuyyFKlaE/uufTDT1IuX+FasUgwIYWcQpTQbzihEruzZs4waB7YMxREO';
  // mdBook's dark themes; the theme is a class on <html>.
  const DARK = ['coal', 'navy', 'ayu'];

  const blocks = [...document.querySelectorAll('pre > code.language-mermaid')];
  if (!blocks.length) return;

  const html = document.documentElement;
  const theme = () => (DARK.some((t) => html.classList.contains(t)) ? 'dark' : 'default');

  const script = document.createElement('script');
  script.src = `https://cdn.jsdelivr.net/npm/mermaid@${MERMAID}/dist/mermaid.min.js`;
  script.integrity = INTEGRITY;
  script.crossOrigin = 'anonymous';
  script.onload = () => {
    const diagrams = blocks.map((code) => {
      const div = document.createElement('div');
      div.className = 'mermaid';
      div.dataset.source = code.textContent;
      div.textContent = code.textContent;
      code.parentElement.replaceWith(div);
      return div;
    });
    let drawn = null;
    const draw = () => {
      const t = theme();
      if (t === drawn) return;
      drawn = t;
      for (const d of diagrams) {
        d.removeAttribute('data-processed');
        d.textContent = d.dataset.source;
      }
      window.mermaid.initialize({ startOnLoad: false, theme: t, securityLevel: 'strict' });
      window.mermaid.run({ nodes: diagrams }).catch((e) => console.error('mermaid:', e));
    };
    draw();
    // Redraw when the reader switches between a light and a dark theme.
    new MutationObserver(draw).observe(html, { attributes: true, attributeFilter: ['class'] });
  };
  document.head.append(script);
})();
