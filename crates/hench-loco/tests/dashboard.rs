use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use hench_loco::AllowedHosts;
use tower::ServiceExt;

use crate::support::{App, config, context, failed_install};

#[tokio::test]
async fn serves_the_dashboard_on_localhost() {
    let app = App::start().await;

    let dashboard = hench_loco::dashboard(&app.ctx, |web| web).unwrap();

    assert_eq!(get(dashboard, "localhost").await, StatusCode::OK);
}

#[tokio::test]
async fn serves_the_hosts_it_is_given() {
    let app = App::start().await;

    let dashboard = hench_loco::dashboard(&app.ctx, |web| {
        web.allowed_hosts(AllowedHosts::new(["jobs.example.com"]))
    })
    .unwrap();

    assert_eq!(
        get(dashboard.clone(), "jobs.example.com").await,
        StatusCode::OK
    );
    assert_ne!(get(dashboard, "example.com").await, StatusCode::OK);
}

#[tokio::test]
async fn the_dashboard_needs_hench_installed() {
    assert!(hench_loco::dashboard(&context(config()), |web| web).is_err());
}

#[tokio::test]
async fn the_dashboard_needs_hench_set_up() {
    assert!(hench_loco::dashboard(&failed_install().await, |web| web).is_err());
}

async fn get(dashboard: Router, host: &str) -> StatusCode {
    let request = Request::get("/")
        .header("host", host)
        .body(Body::empty())
        .unwrap();
    dashboard.oneshot(request).await.unwrap().status()
}
