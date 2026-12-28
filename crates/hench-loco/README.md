# hench-loco

[hench](https://github.com/rkwap/hench) as a [Loco](https://loco.rs) application's background
queue, the way Sidekiq sits under Rails:

- `#[hench::job]` jobs reach the application through its `AppContext`;
- Loco's own `BackgroundWorker`s run on hench too, the mailer's queued delivery included;
- `cargo loco start --worker` runs hench's workers, and `cargo loco jobs` manages its queues;
- hench's dashboard mounts in the application's router.

It needs Loco 1.2 or newer and Rust 1.94, Loco's own minimum.

## Setup

```toml
[dependencies]
hench = "0.1"
hench-loco = "0.1"
```

The application's `queue` configuration picks hench's Redis, concurrency and queues. Queues are
written the Sidekiq way: `"critical,7"` weighs a queue, and without `queues` hench works
`default`.

```yaml
workers:
  mode: BackgroundQueue

queue:
  kind: Redis
  uri: redis://127.0.0.1:6379/7
  num_workers: 2
  queues:
    - critical,7
    - mailer,1
    - default,1
```

Loco's mailer queues its deliveries on `mailer`, and its notifications (Loco 1.3) on
`notifications`: list the ones the application uses, or they're never sent.

Install hench in the `after_context` hook. The closure adds to the builder every hench of the
application starts from (capsules, periodic jobs, middleware); `std::convert::identity` adds
nothing.

```rust
use loco_rs::{Result, app::AppContext};

async fn after_context(ctx: AppContext) -> Result<AppContext> {
    hench_loco::install(ctx, |builder| {
        builder.capsule("imports", |capsule| capsule.concurrency(1).queues(["imports"]))
    })
    .await
}
```

`install` doesn't connect to Redis: like Sidekiq's client, hench connects on first use, so the
application boots while Redis is down. It fails when the configuration isn't `kind: Redis` with
a Redis URL, when hench rejects the configuration (an empty queue name, two jobs with one name),
or when the application already installed hench.

## Jobs

Jobs are hench jobs. `hench_loco::app(job)` gives them the application's `AppContext`, and
`hench_loco::client(&ctx)` the client to push them with:

```rust
use hench::{JobContext, JobError};
use loco_rs::{Error, Result, app::AppContext};

#[hench::job(name = "Reports::BuildJob", queue = "reports")]
async fn build_report(job: &JobContext, report_id: i64) -> Result<(), JobError> {
    let ctx = hench_loco::app(job)?;
    tracing::info!(report_id, environment = %ctx.environment, "building the report");
    Ok(())
}

async fn request_report(ctx: &AppContext, report_id: i64) -> Result<()> {
    let client = hench_loco::client(ctx)?;
    build_report::perform_async(&client, (report_id,))
        .await
        .map_err(Error::wrap)?;
    Ok(())
}
```

Loco's own `BackgroundWorker`s run on hench too: `perform_later` pushes a job named after the
worker, on its `queue()`, with its `tags()`, and its arguments as the job's one argument.

## Running

| Loco | hench |
|---|---|
| `cargo loco start --worker` | runs the workers on the configured queues |
| `cargo loco start --worker=critical,default` | only those queues (Sidekiq's `-q`) |
| `cargo loco start --server-and-worker` | the API and the workers in one process |
| Redis unreachable when the workers start | they try again, waiting up to 30 s between tries |
| stop from the dashboard | shuts the process down, as SIGTERM does (Sidekiq's process exits too) |
| shutdown (Ctrl-C, SIGTERM) | stops fetching, lets running jobs finish (`timeout`, 25 s by default), requeues the rest |
| `provider.running()` | whether this process runs the workers (Sidekiq's `Sidekiq.server?`), for the application's shutdown hook to wait `hench().config().timeout` |
| `cargo loco jobs ...` | lists, retries and clears queues, the scheduled, retry and dead sets; `dump` and `import` keep a hench job's arguments and queue |
| `dangerously_flush: true` | clears every waiting job at boot |

## Dashboard

`hench_loco::dashboard` (the `web` feature, on by default) returns hench's dashboard as a router.
It has no authentication: mount it behind the application's. It answers only `localhost` and IP
addresses unless given its host names.

```rust
use axum::Router;
use hench_loco::AllowedHosts;
use loco_rs::{Result, app::AppContext};

async fn after_routes(router: Router, ctx: &AppContext) -> Result<Router> {
    let dashboard = hench_loco::dashboard(ctx, |web| {
        web.allowed_hosts(AllowedHosts::new(["api.example.com"]))
    })?;
    // Add the application's authentication with `dashboard.layer(...)`.
    Ok(router.nest_service("/jobs", dashboard))
}
```

## Tests

`hench_loco::testing::fake(&ctx)` swaps the application's client for one that captures pushed
jobs (`client.jobs_for("Name")`, `client.drain_for("Name")`), and `inline(&ctx)` for one that
runs each job as it's pushed. Neither touches Redis.

## How Loco's queue maps onto hench

| Loco's `QueueProvider` | hench |
|---|---|
| `enqueue` | a push; `priority` is ignored, since hench orders work by queue. A `#[hench::job]`'s data is its argument list, and it goes to its own queue unless given one |
| `enqueue_batch` | a bulk push (`push_bulk`): not atomic, a failure leaves the batches before it pushed |
| `run(tags)` | the workers, on the tags as queues when given |
| `get_jobs` | `Queued`: queues and the scheduled set; `Processing`: the running jobs as of the last heartbeat; `Failed`: the retry and dead sets. hench keeps no `Completed` or `Cancelled` jobs |
| `cancel_jobs_by_name` | removes the class's jobs from the queues and the scheduled set |
| `clear`, `clear_by_status` | empties the queues and sets of those statuses; running jobs can't be removed |
| `clear_jobs_older_than` | removes the waiting jobs created before then |
| `retry_failed` | moves retrying and dead jobs back to their queue (`retry_all`), or the one with that jid |
| `requeue` | nothing: reliable fetch puts a dead process's jobs back on its own |
| `ping` | `PING`. Loco's `/_readiness` sends it, so the application reports unready while hench's Redis is down |

## Known limits

- Loco 1.3 added retries and unique jobs to `BackgroundWorker`; hench-loco, which also supports
  Loco 1.2, implements neither. Registering a worker whose `max_retries()` isn't 0 fails, and so
  does `perform_later_unique`. Leave `max_retries()` at 0 and hench retries the worker's jobs as
  it does its own, or write the job as a `#[hench::job]` with `retry` and `unique_for`.
- hench holds the application's context weakly (its queue and shared store), since hench lives in
  the application's shared store: a strong copy would keep every booted application, and its
  database pool, alive. A job that runs after its application is gone fails with
  `hench_loco::AppGone`. A registered Loco worker that keeps the context (Loco's `MailerWorker`,
  in worker processes) keeps the application alive anyway, as it does under Loco's own queues.
- The reaper (`queue.reaper`) is ignored: hench recovers orphaned jobs itself.
- hench keys are Sidekiq's, so a Rails application's Sidekiq and hench must use different Redis
  databases, or each takes the other's jobs.

Licensed under the MIT license (see `LICENSE`).
