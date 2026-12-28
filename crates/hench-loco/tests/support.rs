//! What the tests share: an app with hench installed, a Loco worker and hench jobs.

use std::{
    future::Future,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use hench::{HenchBuilder, JobContext, JobError, api::Api, test_util::TestRedis};
use hench_loco::HenchProvider;
use loco_rs::{
    Error, Result,
    app::AppContext,
    bgworker::{BackgroundWorker, Queue},
    config::{Config, QueueConfig},
    environment::Environment,
};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinHandle,
};

/// The longest a test waits for the workers.
pub const WAIT: Duration = Duration::from_secs(10);

/// `tests/config/test.yaml`.
pub fn config() -> Config {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/config");
    Config::from_folder(&Environment::Test, &folder).expect("tests/config/test.yaml")
}

/// The app's context, without hench.
pub fn context(config: Config) -> AppContext {
    AppContext::builder(Environment::Test, config).build()
}

/// The app's context, with `uri` as hench's Redis.
pub fn on_redis(mut config: Config, uri: &str) -> AppContext {
    if let Some(QueueConfig::Redis(queue)) = &mut config.queue {
        queue.uri = uri.to_string();
    }
    context(config)
}

/// The app's context after `hench_loco::install` failed: hench rejected its configuration.
pub async fn failed_install() -> AppContext {
    let mut config = config();
    if let Some(QueueConfig::Redis(queue)) = &mut config.queue {
        queue.queues = Some(vec![String::new()]);
    }
    let ctx = context(config);
    assert!(hench_loco::install(ctx.clone(), fast).await.is_err());
    ctx
}

/// Short intervals, so the tests don't wait on hench's defaults.
pub fn fast(builder: HenchBuilder) -> HenchBuilder {
    builder
        .heartbeat_interval(Duration::from_millis(100))
        .poll_interval_average(Duration::from_millis(100))
        .fetch_timeout(Duration::from_millis(100))
        .timeout(Duration::from_secs(1))
}

/// What [`Probe`] and [`pair`] tell the test.
#[derive(Clone)]
pub struct Reports(mpsc::UnboundedSender<String>);

/// What a [`Probe`] does after reporting its word.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Act {
    Return,
    Fail,
    /// Waits for [`App::release`].
    Hold,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Args {
    pub word: String,
    pub act: Act,
}

impl Args {
    pub fn new(word: &str, act: Act) -> Self {
        Self {
            word: word.to_string(),
            act,
        }
    }
}

/// A Loco worker on the `critical` queue, tagged `probe`.
pub struct Probe {
    reports: Reports,
    release: Arc<Notify>,
}

#[async_trait]
impl BackgroundWorker<Args> for Probe {
    fn queue() -> Option<String> {
        Some("critical".to_string())
    }

    fn tags() -> Vec<String> {
        vec!["probe".to_string()]
    }

    fn build(ctx: &AppContext) -> Self {
        Self {
            reports: ctx.shared_store.get().expect("reports"),
            release: ctx.shared_store.get().expect("release"),
        }
    }

    async fn perform(&self, args: Args) -> Result<()> {
        let _ = self.reports.0.send(args.word);
        match args.act {
            Act::Return => Ok(()),
            Act::Fail => Err(Error::string("probe failed")),
            Act::Hold => {
                self.release.notified().await;
                Ok(())
            }
        }
    }
}

/// A hench job that reports through the app's context.
#[hench::job(name = "Pair")]
pub async fn pair(ctx: &JobContext, left: String, right: u32) -> Result<(), JobError> {
    report(ctx, format!("{left}{right}"))
}

/// A hench job with no arguments, on the `critical` queue.
#[hench::job(name = "Tick", queue = "critical")]
pub async fn tick(ctx: &JobContext) -> Result<(), JobError> {
    report(ctx, "tick".to_string())
}

fn report(ctx: &JobContext, word: String) -> Result<(), JobError> {
    let app = hench_loco::app(ctx)?;
    let reports = app.shared_store.get::<Reports>().expect("reports");
    let _ = reports.0.send(word);
    Ok(())
}

/// An app with hench installed on a Redis of its own, and [`Probe`] registered.
pub struct App {
    pub ctx: AppContext,
    pub queue: Arc<Queue>,
    pub provider: Arc<HenchProvider>,
    reports: mpsc::UnboundedReceiver<String>,
    release: Arc<Notify>,
    _redis: TestRedis,
}

impl App {
    pub async fn start() -> Self {
        Self::with(config()).await
    }

    pub async fn with(config: Config) -> Self {
        let redis = TestRedis::start().await;
        let ctx = on_redis(config, &redis.url());
        let (sender, reports) = mpsc::unbounded_channel();
        ctx.shared_store.insert(Reports(sender));
        let release = Arc::new(Notify::new());
        ctx.shared_store.insert(release.clone());
        let ctx = hench_loco::install(ctx, fast).await.expect("install");
        let queue = ctx.queue_provider.clone().expect("queue provider");
        queue.register(Probe::build(&ctx)).await.expect("register");
        let provider = hench_loco::provider(&ctx).expect("provider");
        Self {
            ctx,
            queue,
            provider,
            reports,
            release,
            _redis: redis,
        }
    }

    /// Runs the workers of `tags` (the configured queues when empty) until shut down.
    pub fn run(&self, tags: &[&str]) -> JoinHandle<Result<()>> {
        let queue = self.queue.clone();
        let tags = tags.iter().map(ToString::to_string).collect();
        tokio::spawn(async move { queue.run(tags).await })
    }

    /// Shuts the workers down and waits for them.
    pub async fn stop(&self, workers: JoinHandle<Result<()>>) {
        self.queue.shutdown().expect("shutdown");
        tokio::time::timeout(WAIT, workers)
            .await
            .expect("workers stopped")
            .expect("workers ran")
            .expect("workers succeeded");
    }

    /// The next word a job reported.
    pub async fn report(&mut self) -> String {
        tokio::time::timeout(WAIT, self.reports.recv())
            .await
            .expect("a report")
            .expect("reports open")
    }

    /// Lets a held [`Probe`] finish.
    pub fn release(&self) {
        self.release.notify_one();
    }

    pub fn api(&self) -> Api {
        Api::from_client(self.provider.client().expect("client"))
    }
}

/// Waits for `check` to find something.
pub async fn eventually<T, F, Fut>(mut check: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(found) = check().await {
            return found;
        }
        assert!(Instant::now() < deadline, "timed out");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
