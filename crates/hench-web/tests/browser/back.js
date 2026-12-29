// After the browser's Back button a list has no row ticked: browsers restore checkboxes by
// their position in the page, so when the list changed meanwhile the tick came back on another
// job, which the next bulk action then changed too. The metrics page charts what is ticked.
// Usage: node back.js <dashboard URL with three retries, and metrics of 8 classes>
const { chromium } = require('playwright');
const { check, done } = require('./support');

(async () => {
  const base = process.argv[2];
  const browser = await chromium.launch();
  try {
    const context = await browser.newContext();
    const page = await context.newPage();
    await page.goto(base + '/retries');
    await page.click('[data-check-item] >> nth=1');
    const selection = () =>
      page.evaluate(() => ({
        ticked: document.querySelectorAll('[data-check-item]:checked').length,
        rows: document.querySelectorAll('[data-check-item]').length,
        enabled: document.querySelectorAll('[data-needs-selection]:not(:disabled)').length,
      }));
    let state = await selection();
    check(state.ticked === 1 && state.rows === 3 && state.enabled > 0, `one of three jobs is ticked (${JSON.stringify(state)})`);
    await page.click('tbody a[href*="/retries/"]');
    await page.waitForLoadState();

    // Meanwhile the first job leaves the list.
    const other = await context.newPage();
    other.on('dialog', (dialog) => dialog.accept());
    await other.goto(base + '/retries');
    await other.click('[data-check-item] >> nth=0');
    await other.click('button[name=delete][data-needs-selection]');
    await other.waitForSelector('.notice');
    await other.close();

    await page.goBack();
    await page.waitForLoadState('load');
    state = await selection();
    check(state.rows === 2, `the list has changed (${state.rows} rows)`);
    check(state.ticked === 0, `no job is ticked after Back (${state.ticked})`);
    check(state.enabled === 0, `the buttons that need a selection are disabled (${state.enabled} enabled)`);

    // The metrics page: other classes ticked than the first five, then Back.
    await page.goto(base + '/metrics');
    const boxes = await page.$$('[data-series-toggle]');
    await boxes[0].uncheck();
    await boxes[6].check();
    await page.click('.metrics-table tbody th a');
    await page.waitForLoadState();
    await page.goBack();
    await page.waitForLoadState('load');
    const classes = await page.evaluate(() => ({
      ticked: Array.from(document.querySelectorAll('[data-series-toggle]:checked')).map((box) => box.closest('th').textContent.trim()).sort(),
      charted: Array.from(document.querySelectorAll('#metrics-chart [data-legend] .legend-item')).map((item) => item.textContent.trim()).sort(),
    }));
    check(classes.charted.length > 0 && JSON.stringify(classes.ticked) === JSON.stringify(classes.charted), `the ticked classes are the charted ones after Back (${classes.ticked} / ${classes.charted})`);
  } finally {
    await browser.close();
  }
  done();
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
