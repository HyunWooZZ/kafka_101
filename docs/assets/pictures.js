// Pictures in the guides and on the quest pages: they take the colors of the
// site's light/dark button, and a click shows one in the full window with its
// numbered steps. Without this script the pictures still show, in the page.
(() => {
  const isDark = () => document.body.dataset.mdColorScheme === "slate";

  async function read(url) {
    const response = await fetch(url);
    if (!response.ok) throw new Error(`${url}: ${response.status}`);
    return response.text();
  }

  // An SVG in an <img> picks its colors with prefers-color-scheme. Chrome
  // answers with the page's setting, Safari always with light. So this puts
  // the answer into the SVG.
  async function paint(img) {
    img.svg ??= await read(img.src); // keeps the text only: a failed read is tried again at the next change
    // Read the setting after the wait: the button may be pressed meanwhile.
    const query = isDark() ? "all" : "not all";
    img.src = "data:image/svg+xml," + encodeURIComponent(img.svg.replace("(prefers-color-scheme:dark)", query));
  }

  const pictures = [...document.querySelectorAll('.md-content img[src*="figures/"]')];
  if (!pictures.length) return;
  const paintAll = () => pictures.forEach((img) => paint(img).catch(() => {})); // keeps the file's own colors
  paintAll();
  new MutationObserver(paintAll).observe(document.body, { attributeFilter: ["data-md-color-scheme"] });

  const dialog = document.createElement("dialog");
  dialog.className = "picture-dialog md-typeset";
  dialog.setAttribute("aria-label", "Enlarged picture");
  dialog.addEventListener("click", () => dialog.close());
  document.body.append(dialog);

  for (const img of pictures) {
    const steps = img.closest("p").nextElementSibling; // the numbered list
    const button = document.createElement("button");
    button.className = "picture";
    button.title = "Enlarge";
    img.replaceWith(button);
    button.append(img);
    button.addEventListener("click", () => {
      if (!img.naturalWidth) return; // not loaded yet, so it has no shape
      const big = img.cloneNode();
      const shape = img.naturalWidth / img.naturalHeight;
      big.style.setProperty("--shape", shape);
      dialog.classList.toggle("tall", shape < 1.65);
      dialog.replaceChildren(big, steps.cloneNode(true));
      dialog.showModal();
    });
  }
})();
