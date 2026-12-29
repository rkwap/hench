use loco_rs::bgworker::BackgroundWorker;

use crate::support::{Act, App, Args, Probe, config, context, failed_install, pair};

#[tokio::test]
async fn fake_captures_jobs_until_drained() {
    let mut app = App::start().await;
    let client = hench_loco::testing::fake(&app.ctx).await.unwrap();

    Probe::perform_later(&app.ctx, Args::new("hi", Act::Return))
        .await
        .unwrap();

    assert_eq!(client.jobs_for("Probe").len(), 1);
    assert_eq!(client.drain_for("Probe").await.unwrap(), 1);
    assert_eq!(app.report().await, "hi");
}

#[tokio::test]
async fn inline_runs_jobs_as_they_are_pushed() {
    let mut app = App::start().await;
    let client = hench_loco::testing::inline(&app.ctx).await.unwrap();

    Probe::perform_later(&app.ctx, Args::new("hi", Act::Return))
        .await
        .unwrap();
    assert_eq!(app.report().await, "hi");
    pair::perform_async(&client, ("a".to_string(), 1))
        .await
        .unwrap();
    assert_eq!(app.report().await, "a1");
}

#[tokio::test]
async fn testing_needs_hench_installed() {
    let ctx = context(config());

    assert!(hench_loco::testing::fake(&ctx).await.is_err());
    assert!(hench_loco::testing::inline(&ctx).await.is_err());
}

#[tokio::test]
async fn testing_needs_hench_set_up() {
    let ctx = failed_install().await;

    assert!(hench_loco::testing::fake(&ctx).await.is_err());
}
