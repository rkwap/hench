// At phone width names stay readable: job classes and queue names are not broken every few
// letters (`overflow-wrap: anywhere` squeezed their columns to a few pixels; web-functional-11),
// nor are limit names and batch ids.
// Muted labels on the secondary surface reach WCAG AA contrast (4.5:1) in both themes
// (web-functional-15). The header's tabs are in sight at every width, or fade out, and show
// their focus ring whole; links in sentences are underlined.
// Usage: node layout.js <dashboard URL with retries, a queue, an embedded process, a limit, a
// batch and a lock whose holder waits in a queue>
const { chromium } = require('playwright');
const { check, done, contrast } = require('./support');

// The contrast of each element matching `selector` against the background it is drawn on.
async function contrasts(page, selector) {
  return page.evaluate((selector) => {
    const background = (node) => {
      for (let current = node; current; current = current.parentElement) {
        const color = getComputedStyle(current).backgroundColor;
        if (color && color !== 'transparent' && !/rgba\(.*,\s*0\)$/.test(color)) {
          return color;
        }
      }
      return 'rgb(255, 255, 255)';
    };
    return Array.from(document.querySelectorAll(selector)).map((node) => ({
      text: node.textContent.trim(),
      color: getComputedStyle(node).color,
      background: background(node),
    }));
  }, selector);
}

(async () => {
  const base = process.argv[2];
  const browser = await chromium.launch();
  try {
    const phone = await browser.newPage({ viewport: { width: 390, height: 900 }, colorScheme: 'light' });
    for (const [path, selector] of [['/retries', 'tbody .job-class'], ['/queues', 'tbody .queue-name'], ['/queues/maintenance', 'tbody .job-class'], ['/limits', 'tbody .limit-name'], ['/batches', 'tbody .batch-bid']]) {
      await phone.goto(base + path);
      const names = await phone.evaluate((selector) =>
        Array.from(document.querySelectorAll(selector)).map((node) => ({
          text: node.textContent.trim(),
          // Of its text: a block has one box, however many lines are in it.
          lines: (() => {
            const range = document.createRange();
            range.selectNodeContents(node);
            return new Set(Array.from(range.getClientRects()).map((box) => Math.round(box.top))).size;
          })(),
        })), selector);
      check(names.length > 0, `${path} lists names`);
      for (const name of names) {
        check(name.lines === 1, `${path}: “${name.text}” is on one line (${name.lines})`);
      }
      const overflow = await phone.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
      check(overflow <= 0, `${path}: the page itself does not scroll sideways (${overflow} px)`);
    }

    // The header's tabs: all in sight on tablets and small windows (they were cut off without a
    // trace between 861 and 1200 px), and never stuck under the fading edge that says there are
    // more of them.
    const tabs = await browser.newPage();
    for (const width of [1280, 1201, 1200, 1024, 960, 390]) {
      await tabs.setViewportSize({ width, height: 900 });
      await tabs.goto(base + '/busy');
      const state = await tabs.evaluate(() => {
        const nav = document.querySelector('.nav');
        const edge = nav.getBoundingClientRect().right - 28;
        const covered = () => Array.from(nav.querySelectorAll('a'))
          .filter((tab) => tab.getBoundingClientRect().right > edge + 1)
          .map((tab) => tab.textContent.trim());
        const first = covered();
        nav.scrollLeft = nav.scrollWidth;
        return { first, scrolled: covered(), mask: getComputedStyle(nav).maskImage };
      });
      if (width >= 960) {
        check(state.first.length === 0, `${width} px: every tab is in sight (not ${JSON.stringify(state.first)})`);
      }
      check(state.scrolled.length === 0, `${width} px: the tabs scroll into full view (not ${JSON.stringify(state.scrolled)})`);
      check(/gradient/.test(state.mask), `${width} px: tabs that do not fit fade out (${state.mask})`);
    }
    // The focus ring of a tab is drawn whole, inside their scrolling box.
    await tabs.focus('.brand');
    await tabs.keyboard.press('Tab');
    const ring = await tabs.evaluate(() => {
      const tab = document.activeElement;
      const style = getComputedStyle(tab);
      const reach = parseFloat(style.outlineWidth) + parseFloat(style.outlineOffset);
      const [box, nav] = [tab.getBoundingClientRect(), document.querySelector('.nav').getBoundingClientRect()];
      return { tab: tab.closest('.nav') !== null, width: parseFloat(style.outlineWidth), above: box.top - reach - nav.top, below: nav.bottom - box.bottom - reach };
    });
    check(ring.tab && ring.width >= 2 && ring.above >= 0 && ring.below >= 0, `the focus ring of a tab is not cut off (${JSON.stringify(ring)})`);
    await tabs.close();

    // The narrowest screens (320 px, or a page zoomed to 400 %): no sideways scroll.
    await phone.setViewportSize({ width: 320, height: 700 });
    for (const path of ['/', '/queues/maintenance', '/metrics', '/locks']) {
      await phone.goto(base + path);
      const overflow = await phone.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
      check(overflow <= 0, `${path}: no sideways scroll at 320 px (${overflow} px)`);
    }

    // A link inside a sentence is underlined: its color alone does not tell it from the text.
    await phone.goto(base + '/locks');
    await phone.click('.lock-holder-link');
    await phone.waitForSelector('.lock-holder a');
    const decoration = await phone.$eval('.lock-holder a', (link) => getComputedStyle(link).textDecorationLine);
    check(decoration === 'underline', `the link to the holder is underlined (${decoration})`);

    for (const scheme of ['light', 'dark']) {
      const page = await browser.newPage({ colorScheme: scheme });
      for (const [path, selector] of [['/', '.fact dt'], ['/busy', '.fact dt'], ['/busy', '.chip-muted']]) {
        await page.goto(base + path);
        const found = await contrasts(page, selector);
        check(found.length > 0, `${scheme} ${path}: ${selector} found`);
        for (const item of found) {
          const ratio = contrast(item.color, item.background);
          check(ratio >= 4.5, `${scheme} ${path}: “${item.text}” ${item.color} on ${item.background} is ${ratio.toFixed(2)}:1`);
        }
      }
      await page.close();
    }
  } finally {
    await browser.close();
  }
  done();
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
