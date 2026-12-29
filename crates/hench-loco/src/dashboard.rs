//! The hench dashboard, for a Loco app to mount.

use axum::Router;
pub use hench_web::{AllowedHosts, HenchWeb};
use loco_rs::{Result, app::AppContext};

/// The dashboard as a router, to mount behind the app's authentication: it has none of its own.
///
/// `configure` sets what the dashboard needs from the app, such as the host names it answers
/// (`HenchWeb::allowed_hosts`; `localhost` and IP addresses only by default).
///
/// # Errors
/// When hench isn't installed, or [`install`](crate::install) failed.
pub fn dashboard(ctx: &AppContext, configure: impl FnOnce(HenchWeb) -> HenchWeb) -> Result<Router> {
    let provider = crate::provider(ctx)?;
    let hench = provider.hench()?;
    Ok(hench_web::router(configure(HenchWeb::new(hench))))
}
