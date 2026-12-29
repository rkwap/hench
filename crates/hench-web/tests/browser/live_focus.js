// "Live" list refresh must not take the keyboard focus away (web-functional-9): while focus
// is on anything inside the page's content (a link, a button, a field), the refresh waits;
// once focus is elsewhere, it swaps the content again. Nor does it take away text being
// selected (it waits), or scroll a wide table back to its first columns. A failing refresh
// shows on the switch, and is announced once, until one succeeds.
// Usage: node live_focus.js <dashboard URL with a 2 s poll interval>
const { chromium } = require('playwright');
const { check, done, eventually } = require('./support');

(async () => {
  const base = process.argv[2];
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage();
    await page.clock.install();
    let fetches = 0;
    page.on('request', (request) => {
      if (request.resourceType() === 'fetch') fetches += 1;
    });
    await page.goto(base + '/retries');
    await page.click('#live-toggle');
    check(await page.getAttribute('#live-toggle', 'aria-pressed') === 'true', 'Live is on');

    const mark = () => page.evaluate(() => { document.querySelector('#content .totals').dataset.mark = 'old'; });
    const swapped = () => page.evaluate(() => document.querySelector('#content .totals').dataset.mark !== 'old');
    const settle = async () => {
      await page.clock.runFor(2_100);
      await page.waitForTimeout(400);
    };

    for (const selector of ['#content .totals a', '#content a[href*="/retries/"]', '#content button[formaction$="/all/delete"]', '#filter-input']) {
      await mark();
      await page.focus(selector);
      const before = fetches;
      await settle();
      await settle();
      const state = await page.evaluate((selector) => ({
        focused: document.activeElement === document.querySelector(selector),
        active: document.activeElement.tagName,
      }), selector);
      check(state.focused, `focus stays on ${selector} (now on ${state.active})`);
      check(!(await swapped()), `the content is not swapped while ${selector} has the focus`);
      check(fetches === before, `no refresh while ${selector} has the focus (${fetches - before} fetches)`);
    }

    // Focus outside the content (the Live switch): the refresh goes on.
    await mark();
    await page.focus('#live-toggle');
    await page.clock.runFor(2_100);
    const refreshed = await eventually(page, () => document.querySelector('#content .totals').dataset.mark !== 'old');
    check(refreshed, 'the content is refreshed once the focus left it');
    check(await page.evaluate(() => document.activeElement.id) === 'live-toggle', 'focus stays on the Live switch');

    // Text selected in a row: the refresh waits.
    await mark();
    await page.evaluate(() => getSelection().selectAllChildren(document.querySelector('tbody .job-class')));
    const selected = await page.evaluate(() => getSelection().toString());
    await settle();
    await settle();
    check(selected !== '' && await page.evaluate(() => getSelection().toString()) === selected, `the selected text stays selected (${selected})`);
    check(!(await swapped()), 'the content is not swapped while text is selected');
    await page.evaluate(() => getSelection().removeAllRanges());

    // A table wider than the window, scrolled to its last columns.
    await page.setViewportSize({ width: 390, height: 900 });
    const scrolled = () => page.evaluate(() => document.querySelector('.table-wrap').scrollLeft);
    await page.evaluate(() => { document.querySelector('.table-wrap').scrollLeft = 150; });
    check(await scrolled() === 150, `the table scrolls sideways (${await scrolled()})`);
    await mark();
    await page.clock.runFor(2_100);
    check(await eventually(page, () => document.querySelector('#content .totals').dataset.mark !== 'old'), 'the content is refreshed once nothing is selected');
    check(await scrolled() === 150, `the table stays scrolled over a refresh (${await scrolled()})`);

    // Refreshes that fail: an error, no answer, another page than the list (a login form).
    const live = () => page.evaluate(() => {
      const button = document.getElementById('live-toggle');
      return {
        stale: button.classList.contains('is-stale'),
        title: button.title,
        status: document.getElementById('live-toggle-status').textContent,
        announced: window.announced,
      };
    });
    await page.evaluate(() => {
      const status = document.getElementById('live-toggle-status');
      window.announced = 0;
      new MutationObserver(() => { window.announced += status.textContent === '' ? 0 : 1; }).observe(status, { childList: true });
    });
    const calm = await live();
    check(!calm.stale && calm.status === '', `nothing is wrong yet (${JSON.stringify(calm)})`);
    const answers = [
      (route) => route.fulfill({ status: 500, contentType: 'text/html', body: 'broken' }),
      (route) => route.abort(),
      (route) => route.fulfill({ contentType: 'text/html', body: '<title>Sign in</title><form></form>' }),
    ];
    let failed = 0;
    await page.route('**/retries', (route) => answers[failed++ % answers.length](route));
    for (let round = 1; round <= answers.length; round += 1) {
      await page.clock.runFor(2_100);
      const until = Date.now() + 5_000;
      while (failed < round && Date.now() < until) {
        await page.waitForTimeout(20);
      }
    }
    check(await eventually(page, () => document.getElementById('live-toggle').classList.contains('is-stale')), 'a failing refresh shows on the switch');
    let state = await live();
    check(/could not be refreshed/.test(state.title) && state.status === state.title, `the switch says so (${JSON.stringify(state)})`);
    check(state.announced === 1, `it is announced once (${state.announced})`);
    check(await page.locator('#content tbody tr').count() > 0, 'the last content stays');
    await page.unroute('**/retries');
    await page.clock.runFor(2_100);
    check(await eventually(page, () => !document.getElementById('live-toggle').classList.contains('is-stale')), 'the next refresh clears it');
    state = await live();
    check(state.title === calm.title && state.status === '', `the switch is as before (${JSON.stringify(state)})`);
  } finally {
    await browser.close();
  }
  done();
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
