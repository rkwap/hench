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

    // The header's tabs: all in sight wherever a row of their own holds them, whatever the width
    // of the font (a fixed breakpoint cut some off beside the switches), and never stuck under the
    // fading edge that says there are more of them.
    const tabs = await browser.newPage();
    for (const spacing of ['normal', '0.03em', '0.08em']) {
      for (const width of [1600, 1440, 1366, 1280, 1240, 1201, 1200, 1024, 960, 390]) {
        await tabs.setViewportSize({ width, height: 900 });
        await tabs.goto(base + '/busy');
        const state = await tabs.evaluate((spacing) => {
          document.body.style.letterSpacing = spacing;
          const nav = document.querySelector('.nav');
          const row = document.querySelector('.app-header-inner');
          const { paddingLeft, paddingRight } = getComputedStyle(row);
          const edge = nav.getBoundingClientRect().right - 28;
          const covered = () => Array.from(nav.querySelectorAll('a'))
            .filter((tab) => tab.getBoundingClientRect().right > edge + 1)
            .map((tab) => tab.textContent.trim());
          const first = covered();
          nav.scrollLeft = nav.scrollWidth;
          return {
            first,
            scrolled: covered(),
            mask: getComputedStyle(nav).maskImage,
            whole: nav.clientWidth >= row.clientWidth - parseFloat(paddingLeft) - parseFloat(paddingRight) - 1,
          };
        }, spacing);
        const at = `${width} px, letters ${spacing}`;
        check(state.first.length === 0 || state.whole, `${at}: every tab is in sight, or they have a whole row (not ${JSON.stringify(state.first)})`);
        if (spacing === 'normal' && width >= 960) {
          check(state.first.length === 0, `${at}: every tab is in sight (not ${JSON.stringify(state.first)})`);
        }
        check(state.scrolled.length === 0, `${at}: the tabs scroll into full view (not ${JSON.stringify(state.scrolled)})`);
        check(/gradient/.test(state.mask), `${at}: tabs that do not fit fade out (${state.mask})`);
      }
    }
    // The header grows with the default font: nothing is cut off at its top, nor covers the tabs.
    // So do the cards of the totals: their labels stay inside.
    for (const [size, width] of [['24px', 1000], ['48px', 1000], ['48px', 320]]) {
      await tabs.setViewportSize({ width, height: 900 });
      await tabs.goto(base + '/busy');
      const { top, bottom, cut } = await tabs.evaluate((size) => {
        document.documentElement.style.fontSize = size;
        const nav = document.querySelector('.nav').getBoundingClientRect();
        const boxes = Array.from(document.querySelectorAll('.brand-name, .tool-button')).map((node) => node.getBoundingClientRect());
        return {
          top: Math.min(...boxes.map((box) => box.top)),
          bottom: nav.top - Math.max(...boxes.map((box) => box.bottom)),
          cut: Array.from(document.querySelectorAll('.total')).filter((card) => card.scrollWidth > card.clientWidth).map((card) => card.textContent.trim()),
        };
      }, size);
      const at = `${width} px, a ${size} font`;
      check(top >= 0 && bottom >= 0, `${at}: the title and the switches are whole, above the tabs (${top}, ${bottom})`);
      check(cut.length === 0, `${at}: the totals fit their cards (not ${JSON.stringify(cut)})`);
    }
    // They stay where they are when the scripts show the switches beside them.
    for (const path of ['/', '/busy']) {
      const tops = [];
      for (const scripts of [false, true]) {
        const context = await browser.newContext({ javaScriptEnabled: scripts, viewport: { width: 1201, height: 900 } });
        const page = await context.newPage();
        await page.goto(base + path);
        tops.push((await page.locator('.nav').boundingBox()).y);
        await context.close();
      }
      check(tops[0] === tops[1], `${path}: the tabs do not move once the scripts run (${tops})`);
    }
    // The focus ring of a tab is drawn whole, inside their scrolling box.
    await tabs.goto(base + '/busy');
    await tabs.focus('#theme-toggle');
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
