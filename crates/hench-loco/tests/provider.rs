use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::Utc;
use hench::{JobPayload, RedisConfig, RedisPool, api::Queue};
use loco_rs::bgworker::{BackgroundWorker, Job, JobStatus, QueueProvider};
use serde_json::json;
use tokio::signal::unix::{SignalKind, signal};

use crate::support::{Act, App, Args, Probe, WAIT, config, eventually, fast, on_redis, pair, tick};

const HOUR: Duration = Duration::from_secs(60 * 60);
/// No Redis listens there.
const DOWN: &str = "redis://127.0.0.1:1";

#[tokio::test]
async fn knows_while_its_workers_run() {
    let app = App::start().await;
    assert!(!app.provider.running());

    let workers = app.run(&[]);
    let provider = &app.provider;
    eventually(|| async move { provider.running().then_some(()) }).await;

    app.stop(workers).await;
    assert!(!app.provider.running());
}

#[tokio::test]
async fn runs_loco_workers() {
    let mut app = App::start().await;
    let jid = Probe::perform_later(&app.ctx, Args::new("hi", Act::Return))
        .await
        .unwrap();

    let workers = app.run(&[]);

    assert_eq!(app.report().await, "hi");
    app.stop(workers).await;
    assert_eq!(jid.len(), 24);
}

#[tokio::test]
async fn worker_tags_pick_the_queues() {
    let mut app = App::start().await;
    Probe::perform_later(&app.ctx, Args::new("skipped", Act::Return))
        .await
        .unwrap();
    let client = app.provider.client().unwrap();
    pair::perform_async(&client, ("a".to_string(), 1))
        .await
        .unwrap();

    let workers = app.run(&["default"]);

    assert_eq!(app.report().await, "a1");
    app.stop(workers).await;
    let queued = app
        .provider
        .get_jobs(Some(&vec![JobStatus::Queued]), None)
        .await
        .unwrap();
    assert_eq!(names(&queued), ["Probe"]);
}

#[tokio::test]
async fn a_stop_from_the_dashboard_shuts_the_process_down() {
    let mut terminate = signal(SignalKind::terminate()).unwrap();
    let app = App::start().await;
    let workers = app.run(&[]);
    let api = &app.api();

    let process =
        eventually(|| async move { api.processes().list().await.unwrap().into_iter().next() })
            .await;
    process.stop().await.unwrap();

    tokio::time::timeout(WAIT, workers)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, terminate.recv()).await.unwrap();
}

#[tokio::test]
async fn keeps_starting_the_workers_while_redis_is_down() {
    let ctx = hench_loco::install(on_redis(config(), DOWN), |builder| {
        let redis = RedisPool::lazy(RedisConfig::new(DOWN).reconnect_retries(0)).unwrap();
        fast(builder).redis(redis)
    })
    .await
    .unwrap();
    let queue = ctx.queue_provider.clone().unwrap();
    let running = queue.clone();
    let workers = tokio::spawn(async move { running.run(Vec::new()).await });

    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!workers.is_finished());
    queue.shutdown().unwrap();

    tokio::time::timeout(WAIT, workers)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn pushes_worker_jobs_in_bulk() {
    let app = App::start().await;

    let mut jids = Probe::perform_all_later(
        &app.ctx,
        vec![Args::new("a", Act::Return), Args::new("b", Act::Return)],
    )
    .await
    .unwrap();

    let jobs = app.provider.get_jobs(None, None).await.unwrap();
    let mut listed = ids(&jobs);
    jids.sort();
    listed.sort_unstable();
    assert_eq!(listed, jids);
    assert_eq!(Queue::new(app.api(), "critical").size().await.unwrap(), 2);
}

#[tokio::test]
async fn dump_and_import_keep_hench_jobs_arguments_and_queue() {
    let mut app = App::start().await;
    let client = app.provider.client().unwrap();
    pair::perform_async(&client, ("a".to_string(), 1))
        .await
        .unwrap();
    tick::perform_async(&client, ()).await.unwrap();
    let folder = std::env::temp_dir().join(format!("hench-loco-dump-{}", std::process::id()));
    let dump = app.queue.dump(&folder, None, None).await.unwrap();
    app.queue.clear().await.unwrap();

    app.queue.import(&dump).await.unwrap();
    std::fs::remove_dir_all(&folder).unwrap();

    assert_eq!(Queue::new(app.api(), "critical").size().await.unwrap(), 1);
    let workers = app.run(&[]);
    let mut reports = vec![app.report().await, app.report().await];
    app.stop(workers).await;
    reports.sort();
    assert_eq!(reports, ["a1", "tick"]);
}

#[tokio::test]
async fn lists_waiting_jobs() {
    let app = App::start().await;
    let probe = Probe::perform_later(&app.ctx, Args::new("hi", Act::Return))
        .await
        .unwrap();
    let client = app.provider.client().unwrap();
    pair::perform_in(&client, HOUR, ("a".to_string(), 1))
        .await
        .unwrap();

    let jobs = app.provider.get_jobs(None, None).await.unwrap();

    assert_eq!(names(&jobs), ["Probe", "Pair"]);
    let (queued, scheduled) = (&jobs[0], &jobs[1]);
    assert_eq!(queued.id, probe);
    assert_eq!(queued.data, json!({ "word": "hi", "act": "Return" }));
    assert_eq!(queued.status, JobStatus::Queued);
    assert_eq!(queued.tags, Some(vec!["probe".to_string()]));
    assert!(queued.created_at.is_some());
    assert_eq!(scheduled.data, json!(["a", 1]));
    assert_eq!(scheduled.status, JobStatus::Queued);
    assert!(scheduled.run_at > Utc::now() + chrono::Duration::minutes(59));
}

#[tokio::test]
async fn lists_jobs_by_age() {
    let app = App::start().await;
    Probe::perform_later(&app.ctx, Args::new("hi", Act::Return))
        .await
        .unwrap();

    let today = app.provider.get_jobs(None, Some(0)).await.unwrap();
    let old = app.provider.get_jobs(None, Some(1)).await.unwrap();

    assert_eq!(names(&today), ["Probe"]);
    assert!(old.is_empty());
}

#[tokio::test]
async fn lists_failed_jobs() {
    let app = App::start().await;
    fail(&app).await;

    let jobs = app
        .provider
        .get_jobs(Some(&vec![JobStatus::Failed]), None)
        .await
        .unwrap();

    assert_eq!(ids(&jobs), ["retrying", "dead"]);
    assert!(jobs.iter().all(|job| job.status == JobStatus::Failed));
    assert!(jobs[0].run_at > Utc::now() + chrono::Duration::minutes(59));
}

#[tokio::test]
async fn lists_running_jobs() {
    let mut app = App::start().await;
    Probe::perform_later(&app.ctx, Args::new("held", Act::Hold))
        .await
        .unwrap();
    let workers = app.run(&[]);
    assert_eq!(app.report().await, "held");
    let provider = &app.provider;

    let running = eventually(|| async move {
        let jobs = provider
            .get_jobs(Some(&vec![JobStatus::Processing]), None)
            .await
            .unwrap();
        (!jobs.is_empty()).then_some(jobs)
    })
    .await;
    let old = provider
        .get_jobs(Some(&vec![JobStatus::Processing]), Some(1))
        .await
        .unwrap();

    assert_eq!(names(&running), ["Probe"]);
    assert_eq!(running[0].status, JobStatus::Processing);
    assert!(old.is_empty());
    app.release();
    app.stop(workers).await;
}

#[tokio::test]
async fn cancels_the_waiting_jobs_of_a_class() {
    let app = App::start().await;
    wait(&app).await;

    app.queue.cancel_jobs("Probe").await.unwrap();

    let jobs = app.provider.get_jobs(None, None).await.unwrap();
    assert_eq!(names(&jobs), ["Pair", "Probe", "Probe"]);
    assert_eq!(ids(&jobs)[1..], ["retrying", "dead"]);
}

#[tokio::test]
async fn clears_jobs_by_status() {
    let app = App::start().await;
    wait(&app).await;

    app.queue
        .clear_by_status(vec![JobStatus::Failed])
        .await
        .unwrap();

    let jobs = app.provider.get_jobs(None, None).await.unwrap();
    assert_eq!(names(&jobs), ["Probe", "Pair"]);
}

#[tokio::test]
async fn clears_jobs_by_age() {
    let app = App::start().await;
    wait(&app).await;

    app.queue
        .clear_jobs_older_than(1, &vec![JobStatus::Queued, JobStatus::Failed])
        .await
        .unwrap();
    let recent = app.provider.get_jobs(None, None).await.unwrap();
    app.provider.clear_jobs_older_than(0, None).await.unwrap();
    let cleared = app.provider.get_jobs(None, None).await.unwrap();

    assert_eq!(recent.len(), 4);
    assert!(cleared.is_empty());
}

#[tokio::test]
async fn clears_every_job() {
    let app = App::start().await;
    wait(&app).await;

    app.queue.clear().await.unwrap();

    assert!(app.provider.get_jobs(None, None).await.unwrap().is_empty());
}

#[tokio::test]
async fn retries_failed_jobs() {
    let app = App::start().await;
    fail(&app).await;

    let none = app.queue.retry_failed(Some("other")).await.unwrap();
    let one = app.queue.retry_failed(Some("dead")).await.unwrap();
    let rest = app.queue.retry_failed(None).await.unwrap();

    assert_eq!((none, one, rest), (0, 1, 1));
    let jobs = app
        .provider
        .get_jobs(Some(&vec![JobStatus::Queued]), None)
        .await
        .unwrap();
    assert_eq!(ids(&jobs), ["retrying", "dead"]);
}

#[tokio::test]
async fn leaves_requeueing_to_hench() {
    let app = App::start().await;

    app.queue.requeue(&10).await.unwrap();
}

/// A job in a queue, a scheduled one, and two failed ones.
async fn wait(app: &App) {
    Probe::perform_later(&app.ctx, Args::new("hi", Act::Return))
        .await
        .unwrap();
    let client = app.provider.client().unwrap();
    pair::perform_in(&client, HOUR, ("a".to_string(), 1))
        .await
        .unwrap();
    fail(app).await;
}

/// A failed job to be retried in an hour (`retrying`), and a dead one (`dead`).
async fn fail(app: &App) {
    let api = app.api();
    api.retries()
        .schedule(SystemTime::now() + HOUR, &failed("retrying"))
        .await
        .unwrap();
    api.dead()
        .schedule(SystemTime::now(), &failed("dead"))
        .await
        .unwrap();
}

fn failed(jid: &str) -> JobPayload {
    let mut job = JobPayload::new("Probe", vec![json!(Args::new(jid, Act::Fail))]);
    job.jid = jid.to_string();
    job.queue = "critical".to_string();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    job.created_at = Some(i64::try_from(now.as_millis()).unwrap());
    job
}

fn names(jobs: &[Job]) -> Vec<&str> {
    jobs.iter().map(|job| job.name.as_str()).collect()
}

fn ids(jobs: &[Job]) -> Vec<&str> {
    jobs.iter().map(|job| job.id.as_str()).collect()
}
