// Renders tessera_poster_A1.html to a vector A1 PDF and a ~1500 px preview PNG.
// Usage: NODE_PATH=<dir>/node_modules node posters/render.cjs   (see README.md)
const path = require("path");
const { chromium } = require("playwright");

(async () => {
  const dir = __dirname;
  const url = "file://" + path.join(dir, "tessera_poster_A1.html");
  const browser = await chromium.launch();
  // 594 x 841 mm at 96 CSS px per inch = 2245 x 3179 px
  const page = await browser.newPage({ viewport: { width: 2245, height: 3179 }, deviceScaleFactor: 1500 / 2245 });
  await page.goto(url, { waitUntil: "load" });
  await page.evaluate(() => document.fonts.ready);

  // Layout check: report any element whose content overflows its box, and the free space above the footer.
  const report = await page.evaluate(() => {
    const out = [];
    for (const el of document.querySelectorAll(".page *")) {
      if (el.closest("svg")) continue;
      if (el.scrollWidth > el.clientWidth + 1 || el.scrollHeight > el.clientHeight + 1) {
        const cs = getComputedStyle(el);
        if (cs.overflow !== "visible" || el.classList.contains("page")) out.push(el.className || el.tagName);
      }
    }
    const small = document.querySelector("section.small").getBoundingClientRect();
    const foot = document.querySelector(".footer").getBoundingClientRect();
    return { overflowing: out, smallBottom: Math.round(small.bottom), footerTop: Math.round(foot.top), gapAboveFooterPx: Math.round(foot.top - small.bottom),
             fonts: [...document.fonts].filter(f => f.status === "loaded").map(f => f.family) };
  });
  console.log(JSON.stringify(report));

  await page.screenshot({ path: path.join(dir, "tessera_poster_A1_preview.png"), fullPage: false });
  await page.pdf({ path: path.join(dir, "tessera_poster_A1.pdf"), width: "594mm", height: "841mm",
                   printBackground: true, margin: { top: 0, right: 0, bottom: 0, left: 0 }, pageRanges: "1" });
  await browser.close();
})();
