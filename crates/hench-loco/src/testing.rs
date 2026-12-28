//! Clients for tests, which need no Redis.

use hench::{Client, testing::Testing};
use loco_rs::{Error, Result, app::AppContext};

/// Swaps the app's client for a fake one: pushed jobs are captured (`client.jobs::<J>()`), and
/// `client.drain::<J>()` runs them, with the app's context as their shared data.
///
/// # Errors
/// When hench isn't installed.
pub async fn fake(ctx: &AppContext) -> Result<Client> {
    install(ctx, Testing::fake).await
}

/// Swaps the app's client for one that runs each job as it's pushed.
///
/// # Errors
/// When hench isn't installed.
pub async fn inline(ctx: &AppContext) -> Result<Client> {
    install(ctx, Testing::inline).await
}

async fn install(ctx: &AppContext, client: fn(&Testing) -> Client) -> Result<Client> {
    let provider = crate::provider(ctx)?;
    let mut testing = Testing::from_builder(provider.builder()?)
        .await
        .map_err(Error::wrap)?;
    for worker in provider.workers() {
        testing = testing.register_dyn(worker);
    }
    let client = client(&testing);
    provider.swap_client(client.clone());
    Ok(client)
}
