//! [`HenchProvider`]: Loco's `QueueProvider` on hench.

use std::{
    pin::pin,
    sync::{
        Arc, Mutex, OnceLock, PoisonError, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::{Stream, StreamExt};
use hench::{
    BulkPush, CancellationToken, Client, ErasedJob, Hench, HenchBuilder, JobPayload, RedisConfig,
    RedisPool,
    api::{Api, JobRecord, JobSet, SortedEntry},
};
use loco_rs::{
    Error, Result,
    bgworker::{Job, JobHandler, JobId, JobStatus, QueueProvider},
    config::{Config, QueueConfig},
};
use serde_json::Value;

use crate::{Configure, app_ref::AppRef, loco_job::LocoJob};

const NOT_REDIS: &str = "hench-loco needs a `queue` configuration of `kind: Redis`";
const NOT_READY: &str = "hench isn't set up: `hench_loco::install` failed";
const DAY: Duration = Duration::from_secs(24 * 60 * 60);
/// How long the workers wait to start again after hench couldn't run them, doubling up to
/// [`RETRY_MAX`].
const RETRY_MIN: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(30);

/// Loco's queue provider on hench, made by [`install`](crate::install).
///
/// The `queue` configuration gives hench its Redis (`uri`), its concurrency (`num_workers`) and
/// its queues (`queues`, as Sidekiq writes them: `"critical,7"` weighs a queue). Worker tags
/// (`cargo loco start --worker critical,default`) replace the queues for that process.
pub struct HenchProvider {
    /// Connects on first use, like Sidekiq's client: the app boots while Redis is down.
    redis: RedisPool,
    concurrency: usize,
    queues: Vec<String>,
    configure: Box<Configure>,
    ready: OnceLock<Ready>,
    /// The client [`testing`](crate::testing) swapped in for pushes.
    testing: RwLock<Option<Client>>,
    workers: Mutex<Vec<Arc<dyn ErasedJob>>>,
    /// Whether [`run`](QueueProvider::run) is running.
    running: AtomicBool,
    stop: CancellationToken,
}

/// What [`install`](crate::install) sets the provider up with.
struct Ready {
    /// The app's final context, jobs' shared data.
    app: AppRef,
    hench: Hench,
}

/// A job waiting in a queue or a sorted set, where it can be removed from.
enum Waiting {
    /// In a queue.
    Queued(JobRecord),
    /// In the scheduled, retry or dead set.
    Set(SortedEntry),
}

/// How the jobs of one class are pushed.
struct Push {
    /// The payload, without arguments.
    template: JobPayload,
    /// A `#[hench::job]`, whose arguments are a list, rather than a Loco worker, whose
    /// arguments are the job's one argument.
    hench_job: bool,
}

impl HenchProvider {
    pub(crate) fn new(config: &Config, configure: Box<Configure>) -> Result<Self> {
        let Some(QueueConfig::Redis(queue)) = &config.queue else {
            return Err(Error::string(NOT_REDIS));
        };
        Ok(Self {
            redis: RedisPool::lazy(RedisConfig::new(queue.uri.clone())).map_err(Error::wrap)?,
            concurrency: usize::try_from(queue.num_workers).unwrap_or(usize::MAX),
            queues: queue
                .queues
                .clone()
                .unwrap_or_else(|| vec!["default".to_string()]),
            configure,
            ready: OnceLock::new(),
            testing: RwLock::new(None),
            workers: Mutex::new(Vec::new()),
            running: AtomicBool::new(false),
            stop: CancellationToken::new(),
        })
    }

    /// The builder every hench of the app starts from: the `queue` configuration, the app's
    /// context as jobs' shared data, then the app's `configure`.
    ///
    /// # Errors
    /// When [`install`](crate::install) failed.
    pub fn builder(&self) -> Result<HenchBuilder> {
        Ok(self.builder_for(&self.ready()?.app))
    }

    fn builder_for(&self, app: &AppRef) -> HenchBuilder {
        (self.configure)(
            Hench::builder()
                .redis(self.redis.clone())
                .concurrency(self.concurrency)
                .queues(self.queues.clone())
                .data(app.clone()),
        )
    }

    /// Builds the client's hench, with the app's final context as jobs' shared data. It doesn't
    /// connect to Redis, but fails on a configuration hench rejects.
    pub(crate) async fn set_up(&self, app: AppRef) -> Result<()> {
        let hench = self.builder_for(&app).build().await.map_err(Error::wrap)?;
        self.ready
            .set(Ready { app, hench })
            .map_err(|_| Error::string(crate::INSTALLED))
    }

    /// The hench [`install`](crate::install) built, which the dashboard reads through.
    ///
    /// # Errors
    /// When [`install`](crate::install) failed.
    pub fn hench(&self) -> Result<&Hench> {
        Ok(&self.ready()?.hench)
    }

    fn ready(&self) -> Result<&Ready> {
        self.ready.get().ok_or_else(|| Error::string(NOT_READY))
    }

    /// The client jobs are pushed with: hench's, or the one [`testing`](crate::testing)
    /// swapped in.
    ///
    /// # Errors
    /// When [`install`](crate::install) failed.
    pub fn client(&self) -> Result<Client> {
        let testing = self
            .testing
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        testing.map_or_else(|| Ok(self.hench()?.client().clone()), Ok)
    }

    pub(crate) fn swap_client(&self, client: Client) {
        *self.testing.write().unwrap_or_else(PoisonError::into_inner) = Some(client);
    }

    /// Whether this process runs hench's workers (`cargo loco start --worker`), like Sidekiq's
    /// `Sidekiq.server?`: from the start of [`run`](QueueProvider::run) until it returns.
    pub fn running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    /// The Loco workers registered so far, as hench jobs.
    pub(crate) fn workers(&self) -> Vec<Arc<dyn ErasedJob>> {
        self.workers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// hench's API on the app's Redis, whatever client pushes jobs.
    fn api(&self) -> Result<Api> {
        Ok(Api::from_client(self.hench()?.client().clone()))
    }

    /// The `#[hench::job]` (or job `configure` registered) called `class`.
    fn hench_job(&self, class: &str) -> Option<&Arc<dyn ErasedJob>> {
        self.ready.get()?.hench.registry().get(class)
    }

    /// How the jobs of `class` are pushed. A hench job goes to its own queue, with its own
    /// retries, unless given a queue: `cargo loco jobs import` gives none.
    fn push(&self, class: String, queue: Option<String>, tags: Option<Vec<String>>) -> Push {
        let options = self.hench_job(&class).map(|job| job.job_options());
        let hench_job = options.is_some();
        let (own_queue, retry) =
            options.map_or((None, None), |options| (options.queue, options.retry));
        let mut template = JobPayload::new(class, Vec::new());
        if let Some(queue) = queue.or(own_queue) {
            template.queue = queue;
        }
        template.retry = retry;
        if let Some(tags) = tags {
            template.tags = tags;
        }
        Push {
            template,
            hench_job,
        }
    }

    /// A job as Loco lists it: a Loco worker's data is its one argument, a hench job's its
    /// argument list.
    fn job(&self, record: &JobRecord, run_at: Option<SystemTime>, status: JobStatus) -> Job {
        let class = record.class().unwrap_or_default();
        let created_at = record.created_at().map(DateTime::<Utc>::from);
        Job {
            id: record.jid().unwrap_or_default().to_string(),
            name: class.to_string(),
            data: match record.args() {
                [args] if self.hench_job(class).is_none() => args.clone(),
                args => Value::Array(args.to_vec()),
            },
            status,
            run_at: run_at
                .map(DateTime::<Utc>::from)
                .or(created_at)
                .unwrap_or_default(),
            interval: None,
            created_at,
            updated_at: None,
            tags: Some(record.tags().into_iter().map(str::to_string).collect()),
            priority: 0,
        }
    }

    /// The waiting jobs in `statuses`: queued (in a queue or scheduled) and failed (to be
    /// retried, or dead). Hench keeps no completed or cancelled jobs.
    async fn waiting(&self, statuses: &[JobStatus]) -> Result<Vec<(JobStatus, Waiting)>> {
        let api = self.api()?;
        let mut waiting = Vec::new();
        if statuses.contains(&JobStatus::Queued) {
            for queue in api.queues().await.map_err(Error::wrap)? {
                for record in collect(queue.jobs()).await? {
                    waiting.push((JobStatus::Queued, Waiting::Queued(record)));
                }
            }
            for entry in collect(api.scheduled().entries()).await? {
                waiting.push((JobStatus::Queued, Waiting::Set(entry)));
            }
        }
        if statuses.contains(&JobStatus::Failed) {
            for set in failed_sets(&api) {
                for entry in collect(set.entries()).await? {
                    waiting.push((JobStatus::Failed, Waiting::Set(entry)));
                }
            }
        }
        Ok(waiting)
    }

    /// Removes the waiting jobs in `statuses` that `remove` picks. Running jobs can't be.
    async fn delete(
        &self,
        statuses: &[JobStatus],
        remove: impl Fn(&JobRecord) -> bool,
    ) -> Result<()> {
        for (_, waiting) in self.waiting(statuses).await? {
            if remove(waiting.record()) {
                waiting.delete().await?;
            }
        }
        Ok(())
    }

    /// The builder of the workers' hench: the Loco workers registered so far, on the queues of
    /// `tags` when given.
    fn worker_builder(&self, tags: &[String]) -> Result<HenchBuilder> {
        let mut builder = self.builder()?;
        for worker in self.workers() {
            builder = builder.register_dyn(worker);
        }
        if !tags.is_empty() {
            builder = builder.queues(tags);
        }
        Ok(builder)
    }

    async fn run_workers(&self, tags: &[String]) -> Result<()> {
        let mut wait = RETRY_MIN;
        loop {
            let hench = self
                .worker_builder(tags)?
                .build()
                .await
                .map_err(Error::wrap)?;
            let ran = hench.run_until(self.stop.clone().cancelled_owned()).await;
            if self.stop.is_cancelled() {
                return ran.map_err(Error::wrap);
            }
            let Err(err) = ran else {
                tracing::warn!("hench's workers were stopped from the dashboard: shutting down");
                shut_the_process_down();
                return Ok(());
            };
            tracing::error!(err = %err, retry_in = ?wait, "hench's workers stopped on an error");
            tokio::select! {
                () = self.stop.cancelled() => return Ok(()),
                () = tokio::time::sleep(wait) => wait = (wait * 2).min(RETRY_MAX),
            }
        }
    }
}

impl Push {
    /// A job's arguments, from the one value Loco gives.
    fn args(&self, args: Value) -> Vec<Value> {
        match args {
            Value::Array(args) if self.hench_job => args,
            args => vec![args],
        }
    }
}

impl Waiting {
    fn record(&self) -> &JobRecord {
        match self {
            Self::Queued(record) => record,
            Self::Set(entry) => entry,
        }
    }

    async fn delete(&self) -> Result<()> {
        match self {
            Self::Queued(record) => record.delete().await.map_err(Error::wrap)?,
            Self::Set(entry) => entry.delete().await.map_err(Error::wrap)?,
        };
        Ok(())
    }

    /// When the job runs: when it's due for a set, else when it was queued.
    fn run_at(&self) -> Option<SystemTime> {
        match self {
            Self::Queued(record) => record.enqueued_at(),
            Self::Set(entry) => Some(entry.at()),
        }
    }
}

/// The set of jobs to be retried, then the dead set.
fn failed_sets(api: &Api) -> [JobSet; 2] {
    [api.retries().into_inner(), api.dead().into_inner()]
}

/// Retries the job with jid `jid` if `set` holds it: 1 if it did, else 0.
async fn retry_one(set: &JobSet, jid: &str) -> Result<u64> {
    let Some(entry) = set.find_job(jid).await.map_err(Error::wrap)? else {
        return Ok(0);
    };
    Ok(u64::from(entry.retry().await.map_err(Error::wrap)?))
}

/// Every status hench has jobs in.
fn every_status() -> Vec<JobStatus> {
    vec![JobStatus::Queued, JobStatus::Processing, JobStatus::Failed]
}

/// Whether the job was created at least `days` days ago.
fn older_than(record: &JobRecord, days: i64) -> bool {
    let age = DAY * u32::try_from(days.max(0)).unwrap_or(u32::MAX);
    let cutoff = SystemTime::now()
        .checked_sub(age)
        .unwrap_or(SystemTime::UNIX_EPOCH);
    record.created_at().is_some_and(|created| created <= cutoff)
}

async fn collect<T>(stream: impl Stream<Item = hench::Result<T>>) -> Result<Vec<T>> {
    let mut stream = pin!(stream);
    let mut items = Vec::new();
    while let Some(item) = stream.next().await {
        items.push(item.map_err(Error::wrap)?);
    }
    Ok(items)
}

/// Shuts the process down as SIGTERM does, which the app answers with its own shutdown.
#[cfg(unix)]
#[allow(unsafe_code)]
fn shut_the_process_down() {
    // SAFETY: signalling the process itself touches no memory.
    unsafe { libc::kill(libc::getpid(), libc::SIGTERM) };
}

#[cfg(not(unix))]
fn shut_the_process_down() {
    tracing::warn!("restart the process to run hench's workers again");
}

#[async_trait]
impl QueueProvider for HenchProvider {
    /// Pushes a Loco worker's job: its arguments are the hench job's one argument. Hench orders
    /// work by queue, not priority, so `priority` is left out.
    async fn enqueue(
        &self,
        class: String,
        queue: Option<String>,
        args: Value,
        tags: Option<Vec<String>>,
        _priority: Option<i32>,
    ) -> Result<Option<JobId>> {
        let push = self.push(class, queue, tags);
        let mut payload = push.template.clone();
        payload.args = push.args(args);
        self.client()?.push(payload).await.map_err(Error::wrap)
    }

    /// Pushes the jobs with hench's bulk push, a round trip per 1,000 jobs. Like Sidekiq's
    /// `push_bulk`, it isn't atomic: when it fails, the batches before the failing one are
    /// pushed.
    async fn enqueue_batch(
        &self,
        class: String,
        queue: Option<String>,
        jobs: Vec<(Value, Option<i32>)>,
        tags: Option<Vec<String>>,
    ) -> Result<Vec<JobId>> {
        let push = self.push(class, queue, tags);
        let args = jobs
            .into_iter()
            .map(|(args, _priority)| push.args(args))
            .collect();
        let jids = self
            .client()?
            .push_bulk(BulkPush::from_template(push.template, args))
            .await
            .map_err(Error::wrap)?;
        Ok(jids.into_iter().flatten().collect())
    }

    async fn register_handler(&self, name: String, handler: JobHandler) -> Result<()> {
        self.workers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Arc::new(LocoJob::new(name, handler)));
        Ok(())
    }

    /// Runs hench's workers, with every `#[hench::job]` and the Loco workers registered so far,
    /// until [`shutdown`](QueueProvider::shutdown). While hench can't run them (its Redis is
    /// unreachable), it tries again, waiting up to 30 seconds. A stop sent from the dashboard
    /// shuts the process down, as it ends `bundle exec sidekiq`.
    async fn run(&self, tags: Vec<String>) -> Result<()> {
        self.running.store(true, Ordering::SeqCst);
        let ran = self.run_workers(&tags).await;
        self.running.store(false, Ordering::SeqCst);
        ran
    }

    /// Hench needs no schema.
    async fn setup(&self) -> Result<()> {
        Ok(())
    }

    async fn clear(&self) -> Result<()> {
        self.clear_by_status(every_status()).await
    }

    /// `PING` on hench's Redis, which Loco's `/_readiness` sends.
    async fn ping(&self) -> Result<()> {
        self.redis.ping().await.map_err(Error::wrap)
    }

    async fn get_jobs(
        &self,
        status: Option<&Vec<JobStatus>>,
        age_days: Option<i64>,
    ) -> Result<Vec<Job>> {
        let statuses = status.cloned().unwrap_or_else(every_status);
        let old = |record: &JobRecord| age_days.is_none_or(|days| older_than(record, days));
        let mut jobs: Vec<Job> = self
            .waiting(&statuses)
            .await?
            .into_iter()
            .filter(|(_, waiting)| old(waiting.record()))
            .map(|(status, waiting)| self.job(waiting.record(), waiting.run_at(), status))
            .collect();
        if statuses.contains(&JobStatus::Processing) {
            for work in self.api()?.work().list().await.map_err(Error::wrap)? {
                let record = work.job();
                if old(&record) {
                    jobs.push(self.job(&record, Some(work.run_at()), JobStatus::Processing));
                }
            }
        }
        Ok(jobs)
    }

    /// Removes the waiting jobs of a worker or job class.
    async fn cancel_jobs_by_name(&self, name: &str) -> Result<()> {
        self.delete(&[JobStatus::Queued], |record| record.class() == Some(name))
            .await
    }

    /// Empties the queues and the scheduled set (`Queued`), and the retry and dead sets
    /// (`Failed`). Running jobs can't be removed.
    async fn clear_by_status(&self, status: Vec<JobStatus>) -> Result<()> {
        let api = self.api()?;
        if status.contains(&JobStatus::Queued) {
            for queue in api.queues().await.map_err(Error::wrap)? {
                queue.clear().await.map_err(Error::wrap)?;
            }
            api.scheduled().clear().await.map_err(Error::wrap)?;
        }
        if status.contains(&JobStatus::Failed) {
            for set in failed_sets(&api) {
                set.clear().await.map_err(Error::wrap)?;
            }
        }
        Ok(())
    }

    async fn clear_jobs_older_than(
        &self,
        age_days: i64,
        status: Option<&Vec<JobStatus>>,
    ) -> Result<()> {
        let statuses = status.cloned().unwrap_or_else(every_status);
        self.delete(&statuses, |record| older_than(record, age_days))
            .await
    }

    /// Hench's reliable fetch puts the jobs of a dead process back in their queue by itself.
    async fn requeue(&self, _age_minutes: &i64) -> Result<()> {
        Ok(())
    }

    /// Retries every failed job (to be retried or dead), or the one with jid `id`.
    async fn retry_failed(&self, id: Option<&str>) -> Result<u64> {
        let mut retried = 0;
        for set in failed_sets(&self.api()?) {
            retried += match id {
                None => set.retry_all().await.map_err(Error::wrap)?,
                Some(id) => retry_one(&set, id).await?,
            };
        }
        Ok(retried)
    }

    fn describe(&self) -> String {
        format!("hench ({} workers on {:?})", self.concurrency, self.queues)
    }

    fn shutdown(&self) -> Result<()> {
        self.stop.cancel();
        Ok(())
    }
}
