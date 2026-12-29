use std::pin::pin;

use futures::{Stream, StreamExt};
use hench::{JobPayload, RetryOption, api::SortedEntry};
use loco_rs::bgworker::BackgroundWorker;
use serde_json::json;

use crate::support::{Act, App, Args, Probe, eventually};

#[tokio::test]
async fn a_failing_worker_s_job_waits_for_a_retry() {
    let mut app = App::start().await;
    Probe::perform_later(&app.ctx, Args::new("oops", Act::Fail))
        .await
        .unwrap();
    let workers = app.run(&[]);
    assert_eq!(app.report().await, "oops");
    let api = &app.api();

    let retry = eventually(|| async move { first(api.retries().entries()).await }).await;

    app.stop(workers).await;
    assert_eq!(retry.args(), [json!({ "word": "oops", "act": "Fail" })]);
    assert_eq!(retry.error_class(), Some("loco_rs::Error"));
    assert_eq!(retry.error_message(), Some("probe failed"));
}

#[tokio::test]
async fn a_worker_s_job_out_of_retries_dies() {
    let mut app = App::start().await;
    let mut job = JobPayload::new("Probe", vec![json!(Args::new("last", Act::Fail))]);
    job.queue = "critical".to_string();
    job.retry = Some(RetryOption::Count(0));
    app.provider.client().unwrap().push(job).await.unwrap();
    let workers = app.run(&[]);
    assert_eq!(app.report().await, "last");
    let api = &app.api();

    let dead = eventually(|| async move { first(api.dead().entries()).await }).await;

    app.stop(workers).await;
    assert_eq!(dead.error_class(), Some("loco_rs::Error"));
}

async fn first(entries: impl Stream<Item = hench::Result<SortedEntry>>) -> Option<SortedEntry> {
    pin!(entries).next().await.map(Result::unwrap)
}
