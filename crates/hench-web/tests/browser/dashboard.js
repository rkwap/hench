// The dashboard's refresh slider shows the interval the live chart polls at, over the whole
// range the server accepts (web-functional-7), and routine polls are not announced to screen
// readers: only a failing refresh is, once (web-functional-10). A refresh leaves the keyboard
// focus on the chart, at the point being explored. After a pause (a hidden or suspended tab, a
// failing refresh) the chart goes on from the counters it finds, without one huge point.
// Usage: node dashboard.js <dashboard URL with a 1 s poll interval> <with 60 s>
const { chromium } = require('playwright');
const { check, done, eventually } = require('./support');

// Answers the page's polls of /stats with the counters of `stats` (which a test changes), and
// polls on demand: the page's clock is paused, so that it polls once as it loads, then once per
// `refresh()`, whose answer, read at once, only comes after `meanwhile()`. `suspend(ms)` jumps
// that clock forward, as waking up does.
async function controlled(browser, base) {
  const page = await browser.newPage();
  const stats = { processed: 100, failed: 0 };
  let answered = Promise.resolve();
  await page.route('**/stats', async (route) => {
    const hench = { ...stats };
    const server_time = await page.evaluate(() => new Date().toISOString());
    await answered;
    await route.fulfill({ json: { hench, redis: {}, server_utc_time: '12:00:00 UTC', server_time } });
  });
  await page.clock.install({ time: new Date('2026-01-01T12:00:00Z') });
  await page.clock.pauseAt(new Date('2026-01-01T12:00:01Z'));
  await page.goto(base);
  const shown = async () => {
    const total = stats.processed.toLocaleString('en');
    check(await eventually(page, `document.querySelector('[data-total="processed"]').textContent === '${total}'`), `the page shows ${total} processed`);
  };
  const refresh = async (meanwhile = async () => {}) => {
    let answer;
    answered = new Promise((resolve) => { answer = resolve; });
    const asked = page.waitForRequest('**/stats');
    await page.clock.runFor(1_000);
    await asked;
    await meanwhile();
    answer();
    await shown();
  };
  const suspend = (ms) => page.clock.fastForward(ms);
  await shown();
  return { page, stats, shown, refresh, suspend };
}

(async () => {
  const [fast, slow] = process.argv.slice(2);
  const browser = await chromium.launch();
  try {
    for (const [base, seconds] of [[fast, 1], [slow, 60]]) {
      const page = await browser.newPage();
      await page.goto(base);
      await page.waitForSelector('#interval-control:not([hidden])');
      const slider = () =>
        page.evaluate(() => {
          const input = document.getElementById('poll-interval');
          return {
            min: input.min,
            max: input.max,
            value: input.value,
            label: document.getElementById('poll-interval-value').textContent.trim(),
            polling: window.hench.pollInterval(),
          };
        });
      let state = await slider();
      check(state.min === '1' && state.max === '60', `the slider covers 1-60 s (${state.min}-${state.max})`);
      check(state.value === String(seconds), `the slider shows ${seconds} s (${state.value})`);
      check(state.label === `${seconds} s`, `the label says ${seconds} s (${state.label})`);
      check(state.polling === seconds * 1000, `the chart polls every ${seconds} s (${state.polling} ms)`);
      await page.$eval('#poll-interval', (input) => {
        input.value = '7';
        input.dispatchEvent(new Event('input', { bubbles: true }));
        input.dispatchEvent(new Event('change', { bubbles: true }));
      });
      state = await slider();
      check(state.label === '7 s' && state.polling === 7000, `moving the slider polls at what it shows (${state.label}, ${state.polling} ms)`);
      await page.close();
    }

    // Polls every second for a few seconds: nothing is announced.
    const page = await browser.newPage();
    await page.goto(fast);
    await page.evaluate(() => {
      window.announced = [];
      for (const region of document.querySelectorAll('[aria-live]:not([aria-live="off"]), [role="status"], [role="alert"], [role="log"]')) {
        new MutationObserver(() => window.announced.push(region.textContent)).observe(region, {
          childList: true,
          characterData: true,
          subtree: true,
        });
      }
    });
    await page.waitForTimeout(3_500);
    let announced = await page.evaluate(() => window.announced);
    check(announced.length === 0, `routine polls are not announced (${JSON.stringify(announced)})`);
    const status = await page.evaluate(() => document.getElementById('live-status').textContent);
    check(/^Updated: \d+ processed, \d+ failed\.$/.test(status), `the status line still has the latest numbers (${status})`);

    // A failing refresh is announced once, however many polls fail.
    await page.route('**/stats', (route) => route.abort());
    await page.waitForTimeout(3_500);
    announced = await page.evaluate(() => window.announced.filter((text) => text.trim() !== ''));
    check(announced.length === 1 && /retrying/.test(announced[0]), `a failure is announced once (${JSON.stringify(announced)})`);
    await page.unroute('**/stats');
    await page.waitForTimeout(2_500);
    announced = await page.evaluate(() => window.announced.filter((text) => text.trim() !== ''));
    check(announced.length === 1, `recovering is quiet (${JSON.stringify(announced)})`);
    await page.close();

    // Exploring the chart with the keyboard, over a refresh.
    {
      const { page, stats, refresh } = await controlled(browser, fast);
      for (const processed of [103, 108, 110]) {
        stats.processed = processed;
        await refresh();
      }
      await page.focus('#live-chart svg');
      await page.keyboard.press('Home');
      await page.keyboard.press('ArrowRight');
      const explored = () => page.evaluate(() => ({
        focused: document.activeElement === document.querySelector('#live-chart svg'),
        point: document.querySelector('#live-chart .chart-tooltip:not([hidden]) strong')?.textContent,
      }));
      let state = await explored();
      check(state.focused && state.point === '5', `the second point is explored (${JSON.stringify(state)})`);
      stats.processed = 111;
      await refresh();
      state = await explored();
      check(state.focused, 'a refresh leaves the focus on the chart');
      check(state.point === '5', `the tooltip stays on its point (${state.point})`);
      await page.keyboard.press('End');
      state = await explored();
      check(state.point === '1', `the keyboard reaches the new point (${state.point})`);
      await page.close();
    }

    // Jobs that ran while the tab was hidden, then while the refresh failed, then while the
    // browser was suspended.
    {
      const { page, stats, shown, refresh, suspend } = await controlled(browser, fast);
      const latest = () => page.evaluate(() => document.getElementById('live-status').textContent);
      stats.processed = 102;
      await refresh();
      check((await latest()).includes(' 2 processed'), `two jobs in one refresh (${await latest()})`);

      const hide = (hidden) => page.evaluate((hidden) => {
        Object.defineProperty(document, 'hidden', { configurable: true, get: () => hidden });
        document.dispatchEvent(new Event('visibilitychange'));
      }, hidden);
      await hide(true);
      await page.clock.runFor(3_000);
      stats.processed = 50_000;
      await hide(false);
      await shown();
      check((await latest()).includes(' 2 processed'), `the jobs of the hidden time are no point of the chart (${await latest()})`);
      stats.processed = 50_004;
      await refresh();
      check((await latest()).includes(' 4 processed'), `the chart goes on from there (${await latest()})`);
      stats.processed = 50_014;
      await refresh();
      const ticks = await page.$$eval('#live-chart text.tick[text-anchor=end]', (texts) => texts.map((text) => text.textContent).filter((text) => !text.includes(':')));
      check(ticks.length > 2 && ticks.every((tick) => /^\d+$/.test(tick)), `the axis counts whole jobs (${ticks})`);
      stats.processed = 50_018;
      await refresh();

      await page.route('**/stats', (route) => route.abort(), { times: 1 });
      await page.clock.runFor(1_000);
      check(await eventually(page, `document.getElementById('live-chart').classList.contains('is-stale')`), 'a refresh fails');
      stats.processed = 90_000;
      await refresh();
      check((await latest()).includes(' 4 processed'), `nor are the jobs of an outage (${await latest()})`);
      stats.processed = 90_001;
      await refresh();
      check((await latest()).includes(' 1 processed'), `the chart goes on after the outage (${await latest()})`);

      stats.processed = 95_000;
      await suspend(3_600_000);
      await shown();
      check((await latest()).includes(' 1 processed'), `nor are the jobs of a suspended hour (${await latest()})`);
      stats.processed = 95_003;
      await refresh();
      check((await latest()).includes(' 3 processed'), `the chart goes on after waking up (${await latest()})`);

      // Suspended while it waited for an answer, which has the counters of before.
      stats.processed = 95_005;
      await refresh(() => suspend(3_600_000));
      stats.processed = 99_000;
      await refresh();
      check((await latest()).includes(' 3 processed'), `nor those of an hour that began during a refresh (${await latest()})`);
      stats.processed = 99_006;
      await refresh();
      check((await latest()).includes(' 6 processed'), `the chart goes on after that too (${await latest()})`);

      for (const processed of [99_013, 99_021]) {
        stats.processed = processed;
        await refresh(() => page.clock.runFor(20_000));
      }
      check((await latest()).includes(' 8 processed'), `slow answers are no pause (${await latest()})`);
      stats.processed = 99_030;
      await suspend(3_000);
      await shown();
      check((await latest()).includes(' 9 processed'), `nor is a late refresh (${await latest()})`);
      await page.close();
    }

    // A shorter interval chosen well after a refresh.
    {
      const { page, stats, refresh } = await controlled(browser, slow);
      await page.clock.runFor(40_000);
      await page.$eval('#poll-interval', (input) => {
        input.value = '1';
        input.dispatchEvent(new Event('change', { bubbles: true }));
      });
      stats.processed = 500;
      await refresh();
      const latest = await page.evaluate(() => document.getElementById('live-status').textContent);
      check(latest.includes(' 400 processed'), `the jobs since the refresh before are shown (${latest})`);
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
