# Changelog

Every notable change to Hench is listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the version numbers follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html): before 1.0, a minor release
(0.x.0) may change the public API, a patch release (0.x.y) does not.

The five crates (`hench`, `hench-macros`, `hench-web`, `hench-server` and `hench-loco`) share one
version and are released together; `hench` requires the `hench-macros` of its own release. For
`hench-server` these rules cover the `hench` command (its command line and its JSON API), not
its library, which exists for that binary.

## [Unreleased]

A new crate for Loco applications, and fixes from a review of the whole repository. The data in
Redis stays compatible with 0.1.0 and 0.1.1: workers of these versions can run beside new ones.

### Security

- `serde_json` 1.0.157 or newer is required: older versions overflow the stack on crafted JSON
  (RUSTSEC-2026-0650) when any crate of the application turns on their `raw_value` feature, as
  axum does. One such job in a queue could abort the workers that fetched it and the dashboards
  that showed it.
- The `hench` command spells out control characters in every id and error message it prints, so
  that nothing stored in Redis can send escape sequences to the terminal.

### Added

- **`hench-loco`**, a new crate: the adapter for the [Loco](https://loco.rs) framework (Loco 1.2
  or newer, Rust 1.94). It makes hench a Loco application's background queue: `#[hench::job]`
  jobs reach the application's context, Loco's own workers and its mailer's queued delivery run
  on hench, `cargo loco start --worker` runs the workers, `cargo loco jobs` manages the queues,
  and the dashboard mounts in the application's router. Its
  [README](crates/hench-loco/README.md) covers the setup and the known limits.
- `hench stats --json` includes the periodic, batches, limits and locks sections in use.
- JSON API: the `409` for a duplicate job names its holder in `duplicate_of`.
- Dashboard: the Live switch shows when a refresh fails.

### Changed

- Pushes refuse arguments nested more than 125 levels deep: workers could not read such jobs,
  which went straight to the dead set.
- New cron expressions with an empty list item (`5,`) or a name outside its field
  (`0 9 MON * *`, which ran on the 1st of the month) are refused, so `build` fails for a
  schedule defined that way; schedules already stored keep running.
- After a Redis command times out, the next one opens a new connection. While Redis cannot be
  reached at all, a push therefore waits for the reconnection attempts (`reconnect_retries`), as
  it already did after a dropped connection, instead of one response timeout. Idle connections
  send TCP keep-alives.
- Waiters for a concurrency slot ask Redis less and less often the longer they wait (up to 400 ms
  apart) instead of up to 100 times a second; the refusals counted drop accordingly.
- After `release_unique_lock` answered `Ok(false)`, the job's retries no longer take the lock.
- Under a busy throttle or limit, workers no longer count every process of the cluster each time
  a parked job comes due.
- `hench web`: `HENCH_WEB_READ_ONLY` and `HENCH_WEB_API` also take `1`/`0`, `yes`/`no`,
  `on`/`off` and an empty value. A `--username` with a colon (it could never log in) and a
  `--prefix` with `.` or `..` segments are refused.
- `hench enqueue` and `hench periodic add` refuse a blank `--queue` and control characters in
  names, like the JSON API.
- `hench queues`, `hench processes` and `hench stats <section>` read only what they print;
  `hench stats version` needs no Redis.

### Fixed

- **Redis connections**
  - A connection that went silent (a dead host, a hung server, a load balancer that forgot it)
    is replaced after a timeout, also when every caller gives up sooner, as the health checks of
    `hench web` do. Workers, clients and probes stayed stuck on it, also behind Sentinel.
  - A password refused while reconnecting is tried again instead of failing every later command.
  - While no sentinel answers, concurrent callers fail together, not one after the other.
  - A process that only pushes unique jobs, releases locks or deletes batches finds the new
    primary after a failover: it got `READONLY` for good, or answers from the old data ("not held",
    "duplicate"). With basic fetch, the lock of a job that ends just after a failover is released.
  - On Redis 6.2, `READONLY`, `OOM`, `MISCONF` and `NOREPLICAS` errors raised inside scripts are
    recognized: workers reconnect after a failover and wait out an outage, as on Redis 7.
- **Workers and clients**
  - `Duration::MAX` for `poll_interval_average`, `initial_scheduler_wait`, `orphan_grace` or
    `periodic_check_interval` no longer ends the scheduler, the orphan check or the periodic
    poller.
  - Jobs pushed with `.not_unique()`, `.no_throttle()` or `.tags([])` keep that choice when they
    are scheduled, retried or moved, whatever the client's `default_job_options`.
  - A due job rescheduled while the scheduler was busy with it keeps its new time, and so does a
    periodic schedule given a new definition.
  - systemd watchdog keep-alives go on through the last cleanups and the `exit` callbacks.
  - `[production] concurrency` and `queues` win over a top-level `[capsules.default]`.
  - `#[hench::job]` accepts options that come through `macro_rules!` fragments.
  - `J::set().tags([])` clears the job type's tags, and `perform_bulk_at` of no jobs returns no
    jids instead of an error.
  - `metrics::Counts::timed` is 0, not the successes, when every success was over a limit or
    skipped.
- **Periodic jobs**
  - A fixed time in the hour before the spring clock change (`30 1 * * *` in Paris, `@daily` in
    London) no longer gets a second tick right after it, and one skipped by a change that ends
    at midnight (Greenland) also runs on restricted weekdays.
  - A dense range in the hour that autumn repeats (`0-59 2 * * *`) no longer stops its schedule
    after an outage across that hour.
  - `7L` is the last Sunday of the month, as documented; `, * * * *` is refused at once instead
    of blocking for seconds.
  - An `All` catch-up no longer runs a period twice when hosts disagree on a time zone's rules.
  - A schedule given a new definition neither shows an error of the old one nor waits up to ten
    minutes for the workers that could not read that one.
  - `PeriodicSet::entries` and `repair` skip no schedule when others are removed meanwhile.
  - "Enqueue now" of a unique schedule returns its job when Redis's reply is lost.
  - A worker with `periodic_poller(false)` retries a failed registration after 5 s, not a
    minute.
  - Schedules made unique or throttled by `default_job_options` alone use the job type's
    `unique_key` and `throttle_key`, and a job type that leaves its `unique_for` to these options
    can be scheduled.
- **Batches and workflows**
  - Deleting or killing a member that a worker had already taken no longer counts it dead, which
    ran the `complete` and `death` callbacks too early.
  - A member that client middleware stops from being pushed back after an interruption counts as
    dead; its batch used to wait until it expired.
  - A batch with 8 000 child batches or more can be cancelled.
  - A batch does not expire while a member waits for its retry.
  - A commit whose reply was lost is sent again past a server that answers `LOADING` or `BUSY`,
    instead of failing as if nothing had been written.
  - `Workflow::start` refuses what would stall a later stage (`OnConflict::Replace`, a
    description too long, arguments nested too deeply), and `expires_in` and `linger` apply to
    every stage.
  - The jobs of a workflow stay unique and throttled, or not, as they were at its start, whatever
    the `default_job_options` of the workers that start its stages; these no longer apply to the
    steps between the stages, which they could throttle or keep from being retried.
  - `Batches::wait` accepts any timeout, and `Batches::search` applies a `BatchFilter::Text`.
- **Rate limiting**
  - A slot is given back at once when the future of an `acquire` or a `release` is dropped
    before Redis answered.
  - The leases of running holders are renewed while Redis is over `maxmemory`; they lapsed and
    let others over the limit.
  - `leaky` and `points` limits count exactly: a burst is the whole limit (`leaky=6/1s` granted
    5) and no unit comes back early, at any rate.
  - `Permit::lost` resolves as soon as the lease ends when Redis cannot be reached; a lost lease
    counts one overage, not two; a points refund is never applied twice.
  - Reading the usage of a large window no longer holds Redis for milliseconds.
  - Decimal periods such as `2.01s` are accepted, and the "another definition" warning names the
    limit that changed.
- **Unique jobs**
  - `DeadSet::kill` and `kill_with_error` release the lock the job holds.
  - A job that client middleware postpones as it moves to its queue keeps its lock for the new
    wait.
  - `hench locks show` and the dashboard find a holder waiting in its `retry_queue`, and show
    "Holder runs" only while that time is to come.
  - No warning of a lost lock when an acknowledgement is sent again.
- **Dashboard**
  - After the browser's Back button, a tick could come back on another job, which the next bulk
    action then changed.
  - A cookie with a non-ASCII value, set by the host application, no longer makes every action
    answer `403`.
  - The tabs get a row of their own wherever they do not fit beside the title and the switches,
    whatever the font: on tablets and small windows the last ones were cut off.
  - Lists keep their order, state, filter and page size across pages, filters and actions, also
    behind a proxy that rewrites `Host`; pages past the end of a batch's lists show the last
    one.
  - Live refreshes keep selected text and scrolled tables. The live chart keeps the keyboard
    focus, counts whole jobs and leaves out the time it was hidden or suspended; metrics classes
    keep their colors.
  - Limit names and batch ids stay whole on phones, custom tabs may have a query, and notices
    name what they are about; several accessibility fixes.
- **The `hench` command and the JSON API**
  - Killing a job from `hench web` no longer trims the dead set to the library's defaults (10
    000 jobs, 180 days): the workers trim it, with their own limits.
  - The `401`, `408` and `413` of the JSON API are JSON, like its other errors; pages far past
    the end are empty instead of a `503`.
  - `hench queues | head -1` is no failure, and a standard error that cannot be written no
    longer stops the command.
  - `--args -5` and `--unique-key -5` are read as values, not as options.
- **Testing**
  - Fake clients leave the other captured jobs alone when a push replaces one, treat the locks
    of interrupted and parked jobs as workers do, no longer lose an interrupted `Expired` job,
    and work under any executor.
  - With `TestLimits::InMemory`, a job refused by its throttle no longer frees a running job's
    slot.

Planned for 0.2 (the [roadmap](docs/ROADMAP.md) says what each item brings and what to do until
then):

- **Queue limits**: a concurrency or rate limit on a whole queue, checked when workers fetch
  from it.
- **Staged batch commits**: batches larger than `batch_max_commit_jobs` (10 000 jobs) defined
  in one go, and still visible all at once.
- **Batch cancellation seen sooner**: iterable jobs that check their batch at each checkpoint,
  and a process-wide cache of cancelled batches.
- **Batch tags**, searchable on Redis 7.4 or newer.
- **A lean lock mode for unique jobs**, if users ask for it.

## [0.1.1] - 2026-11-15

A patch release: the dashboard reads better, and a running job uses less memory. Nothing
changes in the API, the command line or the data in Redis.

### Added

- The deployment guide has a **Memory** section: what a worker's resident memory means, how to
  tell allocator retention from a leak, and why to use jemalloc (with measurements from the
  new `ci/memory.sh` and `examples/memory.rs`).

### Changed

- A running job holds one copy less of its payload (the context is reused when no server
  middleware changed the job): about 10 % less memory allocated per job, more for large
  arguments.
- **Dashboard polish** (`hench-web`):
  - Memory sizes use the unit that fits: `44.7 MB` and `1.86 GB`, where 0.1.0 showed
    `45,780 KB` (KB up to 100,000 KB) and whole megabytes.
  - Times never wrap inside a table cell (`37 seconds ago`), and the totals at the top of each
    page keep a nine-digit count on one line by scaling with their tile.
  - The Periodic list fits the page: next runs show a short time on the schedule's clock
    (`2026-11-16 03:30 UTC`), long schedule names and job classes wrap at their separators
    (`::`, `_`, `-`), arguments take two lines at most, and each row's actions are stacked in
    a narrow column instead of being scrolled out of sight.
  - Phones: no page scrolls sideways any more (long job classes in headings and chart
    legends wrap), detail tables put each label above its value, and the tab bar fades at its
    edge and scrolls to the current tab.
  - The Limits and Batches filters say what they match (`Limit name or key`,
    `Batch ID or description`, not `Any job content`), the Limits selection is labelled
    `Selected limits`, a batch's page has a heading of the usual size, and the summaries of
    both pages line up with their panels.
  - Errors in the retries and dead lists keep the text color (they still link to the job),
    and pages are up to 1440 px wide (1320 px before).

## [0.1.0] - 2026-11-03

The first release: background jobs for tokio applications, with the architecture, Redis data
model and semantics of Sidekiq 8.1, the Pro and Enterprise features unique jobs, periodic jobs,
batches and rate limiting, and a dashboard.

### Added

- **Jobs.** `#[hench::job]` turns an `async fn` (or an `impl Job` block) into a job type that
  registers itself, or implement `Job` by hand. Each job type can set its queue, its retries (a
  count, or a time limit with `retry_for`), backtraces, tags, the dead-set opt-out, its log
  level, a unique lock and a throttle. Arguments are serde types, checked when the job is
  pushed.
- **Client.** Push a job now, after a delay, at a time or in bulk (optionally spread over a
  period), with custom payload fields; raw pushes for jobs other services consume; client
  middleware; pushes retried through a Redis failover; fake and inline clients for tests.
- **Workers.** Any concurrency, several capsules with their own queues and concurrency, strict,
  weighted or random queue order, pausable queues, server middleware, and lifecycle hooks
  (startup, quiet, shutdown, exit, heartbeat). Graceful and hard shutdowns requeue unfinished
  jobs, and a thread of its own keeps each process's heartbeat alive.
- **Delivery.** Reliable fetch, the default, keeps each job in its process's in-progress list
  until its outcome is written, so a crashed process loses nothing: an orphan check (every
  `orphan_check_interval`, 60 s by default) that finds the process's heartbeat gone, and still
  gone after `orphan_grace` (30 s), pushes its jobs back to their queues, about 1.5 to 2.5
  minutes after the crash. Basic fetch is available too (cheaper; the jobs a crashed process
  was running are lost).
- **Crash-loop protection.** A job that kills the process running it (an out-of-memory kill,
  an abort, a crash in foreign code, a panic in a binary built with `panic = "abort"`) is
  recovered at most `max_recoveries` times (`HenchBuilder::max_recoveries`, or
  `max_recoveries` in the worker's file; 3 by default, counted for 72 hours after the last
  recovery). At its next crash it goes to the dead set with the error class
  `hench::CrashLoop` and a message saying how often it was recovered: its batch counts it dead,
  its unique lock is released, and the death handlers run once. Jobs recovered for the first
  time go back at once; a job recovered before comes back alone, one per orphan check, so only
  the culprit is buried, not the jobs that happened to run beside it. An iterable job that
  saves progress between crashes starts its count again, and jobs requeued at a shutdown are
  never counted.
- **Retries.** Exponential backoff with jitter (Sidekiq's formula), `retry_in` and
  `retries_exhausted` hooks, a dead set trimmed by age and size, error and death handlers.
  Outcome writes are retried through Redis outages.
- **Scheduler.** Scheduled jobs and retries reach their queues through a scheduler that leases
  due jobs, so a crash or a lost reply delays a job instead of losing it, and that adapts its
  polling to the number of processes.
- **Data API** (`hench::api`): statistics, queues, retries, scheduled and dead jobs, processes
  and running jobs, with atomic moves (retry, kill, enqueue now) and remote quiet and stop.
- **Unique jobs.** A lock per job type and arguments, taken atomically with the push and
  released when the job succeeds, when it starts, or when its time is up; duplicates are
  dropped, refused with an error, or replace the waiting job (debouncing). The `UniqueLocks` API
  lists and releases locks.
- **Periodic jobs.** Cron expressions (with Vixie cron's rules at daylight saving changes) or
  fixed intervals, IANA time zones, catch-up policies after downtime, and one push per tick
  across every process, without a leader. Schedules are defined in code, in the worker's file,
  or at runtime through the API (`Api::periodic()`) and `hench periodic add`.
- **Batches and workflows.** Callbacks when a group of jobs completes, succeeds or has a job
  die, nested batches, jobs added later, cancellation, the `Batches` API, and workflows that
  run stages of jobs one after the other. `Workflow::start` checks every stage against
  `batch_max_commit_jobs` before it writes anything (`BatchError::StageTooLarge`).
- **Rate limiting.** Limiters inside jobs (concurrency, window, bucket, leaky bucket, points)
  and throttles checked before a job starts, shared by every process. A job over its limit
  waits in the schedule for its slot in the limit's wait line, without using a retry, and
  keeps its place when it comes back. `try_acquire` never takes a place in the line; `acquire`
  in a job does.
- **Metrics.** Execution counts, failures, time and histograms per job class, and deploy
  marks.
- **Iterable jobs.** Jobs that save their position, resume after an interruption, a failure or
  a deploy, and can be cancelled.
- **Testing.** Capture jobs in memory (`Client::fake()`), run them as they are pushed
  (`Client::inline(..)`) or call one directly (`perform_inline`); limits in memory on tokio's
  clock (`TestLimits::InMemory`). `hench::test_util` (feature `test-util`) runs a private
  `redis-server` for each integration test.
- **Operations.** TLS (`rediss://`, through rustls with the `ring` provider, which hench
  installs as the process default unless the application installed one), Unix socket and
  Redis Sentinel connections. systemd `Type=notify` with watchdog keep-alives. Per-job log
  levels through `tracing`. `SIGTTIN` logs the busy jobs. A worker command line with a TOML
  configuration file (`hench::cli`, feature `cli`).
- **Dashboard** (`hench-web`), an `axum::Router` to mount in an application:
  - live and historical statistics, busy processes, queues, retries, scheduled and dead jobs
    with bulk actions, and metrics charts;
  - the Periodic, Batches, Limits and Locks tabs, each of which can be turned off;
  - dark mode and read-only mode;
  - CSRF protection, Host checks and a strict content security policy;
  - routes of your own behind the same protections, in the dashboard's layout.
- **The `hench` command** (`hench-server`, `cargo install hench-server --locked`):
  - a standalone dashboard with Basic authentication;
  - a JSON API (`--api`) to inspect and enqueue jobs and to manage the features: each process
    of `GET /api/v1/processes` lists the names of its queues and its capsules by name;
  - `stats`, `processes`, `queues`, `quiet`, `stop`, `enqueue`, `periodic`, `batches`,
    `limits` and `locks` subcommands, with `--json` output for the reports.
- **Documentation and benchmarks.** The README introduces Hench; the guide (`docs/guide`)
  covers each topic on a page of its own, with examples the test suite compiles; `benchmarks/`
  ports Sidekiq's three benchmark scripts (`bin/sidekiqload`, `bin/multi_queue_bench`,
  `bin/webload`) and records Hench and Sidekiq 8.1.7 running them on the same machine. Redis
  connections turn `TCP_NODELAY` on (redis-rs leaves it off), so that commands on the
  connection a process's processors share are not held back by Nagle's algorithm when Redis is
  on another machine.

### Known limitations

- After a crash loop, the jobs that ran beside the poison pill come back one at a time, at
  most one per orphan check, so they run minutes later; while they wait they are in the
  `recovery-suspects` sorted set, which the dashboard does not show.
- A freed throttle permit is not handed straight to a waiting job: throttled jobs shorter than
  the scheduler's round trip drain at about two thirds of their limit (`max_wait` keeps them
  waiting in the process instead).
- Nothing warns when a workflow's callback lands in a queue that no process works on.
- A job requeued by a shutdown after it gave its unique lock up (`until: start`) counts a lapse
  of its lock when it succeeds.
- Pushes by class name (`hench enqueue`, `POST /api/v1/jobs`, `hench periodic add`, raw
  `JobPayload` pushes) know no job type: they get the default queue and retries and no throttle
  unless they name them.
- The dashboard is in English only and does not create or edit schedules (the API and `hench
  periodic add` do); a queue named `.` or `..` cannot be opened from it.
- TLS through Sentinel (`rediss+sentinel://`) is refused, and the `hench` command has no
  options for a private certificate authority or a client certificate.
- Of the Redis-compatible servers, Valkey 9 passes the test suite (run by hand, not in CI);
  Dragonfly should work but is not tested.

### Requirements

- Rust 1.88 or newer (edition 2024).
- Redis 6.2 or newer, with `maxmemory-policy noeviction` (workers warn otherwise) and
  persistence (AOF) if jobs must survive a Redis restart.

[Unreleased]: https://github.com/rkwap/hench/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/rkwap/hench/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/rkwap/hench/releases/tag/v0.1.0
