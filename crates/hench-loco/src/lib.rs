#![doc = include_str!("../README.md")]
// The other crates forbid it: `provider` signals its own process.
#![deny(unsafe_code)]
#![warn(missing_docs)]
#![cfg_attr(not(test), warn(clippy::unwrap_used, clippy::expect_used))]

mod app_ref;
mod loco_job;
mod provider;

#[cfg(feature = "web")]
mod dashboard;
pub mod testing;

use std::sync::Arc;

use hench::{Client, HenchBuilder, JobContext, JobError};
use loco_rs::{Error, Result, app::AppContext, bgworker::Queue};

use crate::app_ref::AppRef;

#[cfg(feature = "web")]
pub use dashboard::{AllowedHosts, HenchWeb, dashboard};
pub use provider::HenchProvider;

/// What the app adds to every hench it builds: capsules, periodic jobs, middleware, shared data
/// beyond the `AppContext`...
pub type Configure = dyn Fn(HenchBuilder) -> HenchBuilder + Send + Sync;

const NOT_INSTALLED: &str = "hench isn't installed: call `hench_loco::install` in `after_context`";
const APP_GONE: &str = "hench_loco::AppGone";
const INSTALLED: &str = "hench is already installed on this app";

/// Makes hench the app's background queue. Call it from `Hooks::after_context`; `configure`
/// adds to the builder every hench of the app starts from.
///
/// It doesn't connect to Redis: like Sidekiq's client, hench connects on first use, so the app
/// boots while Redis is down. Loco's `/_readiness` pings it, though, as it does Loco's own
/// queues: the app reports unready until hench's Redis answers.
///
/// # Errors
/// When the `queue` configuration isn't `kind: Redis` with a Redis `uri`, or hench rejects the
/// configuration, or hench is already installed.
pub async fn install<F>(mut ctx: AppContext, configure: F) -> Result<AppContext>
where
    F: Fn(HenchBuilder) -> HenchBuilder + Send + Sync + 'static,
{
    if ctx.shared_store.contains::<Arc<HenchProvider>>() {
        return Err(Error::string(INSTALLED));
    }
    let provider = Arc::new(HenchProvider::new(&ctx.config, Box::new(configure))?);
    let queue = Arc::new(Queue::from_provider(provider.clone()));
    ctx.queue_provider = Some(queue.clone());
    ctx.shared_store.insert(provider.clone());
    provider.set_up(AppRef::new(&ctx, &queue)).await?;
    Ok(ctx)
}

/// The app's context, for a job: `let ctx = hench_loco::app(job)?;`.
///
/// # Errors
/// When the job runs outside an app with hench installed, or after the app shut down.
pub fn app(job: &JobContext) -> std::result::Result<AppContext, JobError> {
    job.data::<AppRef>()?
        .upgrade()
        .ok_or_else(|| JobError::new(APP_GONE, "the app shut down"))
}

/// The client to push jobs with: `my_job::perform_async(&hench_loco::client(&ctx)?, args)`.
///
/// # Errors
/// When hench isn't installed.
pub fn client(ctx: &AppContext) -> Result<Client> {
    provider(ctx)?.client()
}

/// The provider [`install`] put in the app's shared store.
///
/// # Errors
/// When hench isn't installed.
pub fn provider(ctx: &AppContext) -> Result<Arc<HenchProvider>> {
    ctx.shared_store
        .get::<Arc<HenchProvider>>()
        .ok_or_else(|| Error::string(NOT_INSTALLED))
}
