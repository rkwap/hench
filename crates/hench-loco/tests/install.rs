use std::sync::Arc;

use loco_rs::config::QueueConfig;

use crate::support::{App, config, context, failed_install, fast, on_redis, pair};

#[tokio::test]
async fn install_makes_hench_the_app_s_queue() {
    let app = App::start().await;

    assert_eq!(
        app.queue.describe(),
        r#"hench (2 workers on ["critical,2", "default,1"])"#
    );
    app.queue.setup().await.unwrap();
    app.queue.ping().await.unwrap();
    assert!(app.provider.hench().is_ok());
    hench_loco::client(&app.ctx).unwrap();
}

#[tokio::test]
async fn install_defaults_to_the_default_queue() {
    let mut config = config();
    if let Some(QueueConfig::Redis(queue)) = &mut config.queue {
        queue.queues = None;
    }

    let app = App::with(config).await;

    assert_eq!(app.queue.describe(), r#"hench (2 workers on ["default"])"#);
}

#[tokio::test]
async fn install_needs_a_redis_queue() {
    let mut config = config();
    config.queue = None;

    let err = hench_loco::install(context(config), fast)
        .await
        .err()
        .unwrap();

    assert!(err.to_string().contains("`kind: Redis`"), "{err}");
}

#[tokio::test]
async fn install_rejects_a_url_that_isn_t_redis() {
    assert!(
        hench_loco::install(on_redis(config(), "http://nope"), fast)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn the_app_boots_while_redis_is_down() {
    let ctx = hench_loco::install(on_redis(config(), "redis://127.0.0.1:1"), fast)
        .await
        .unwrap();

    assert!(hench_loco::provider(&ctx).unwrap().hench().is_ok());
}

#[tokio::test]
async fn a_failed_install_leaves_hench_unusable() {
    let ctx = failed_install().await;

    let provider = hench_loco::provider(&ctx).unwrap();
    let err = hench_loco::client(&ctx).unwrap_err();
    assert!(err.to_string().contains("isn't set up"), "{err}");
    assert!(provider.builder().is_err());
    assert!(provider.hench().is_err());
}

#[tokio::test]
async fn the_client_needs_hench_installed() {
    let ctx = context(config());

    let err = hench_loco::client(&ctx).unwrap_err();

    assert!(err.to_string().contains("hench_loco::install"), "{err}");
}

#[tokio::test]
async fn install_refuses_a_second_install() {
    let ctx = hench_loco::install(context(config()), fast).await.unwrap();

    let err = hench_loco::install(ctx, fast).await.err().unwrap();

    assert!(err.to_string().contains("already installed"), "{err}");
}

#[tokio::test]
async fn hench_does_not_keep_the_app_alive() {
    let ctx = hench_loco::install(context(config()), fast).await.unwrap();
    let store = Arc::downgrade(&ctx.shared_store);

    drop(ctx);

    assert!(store.upgrade().is_none());
}

#[tokio::test]
async fn jobs_fail_once_the_app_is_gone() {
    let app = App::start().await;
    let client = hench_loco::testing::fake(&app.ctx).await.unwrap();
    pair::perform_async(&client, ("a".to_string(), 1))
        .await
        .unwrap();

    drop(app);

    let err = client.drain_for("Pair").await.unwrap_err();
    assert!(err.to_string().contains("the app shut down"), "{err}");
}
