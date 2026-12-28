//! [`AppRef`]: the app's context, held without keeping the app alive.

use std::sync::{Arc, Weak};

use loco_rs::{
    app::{AppContext, SharedStore},
    bgworker::Queue,
};

/// The app's context for jobs. hench lives in the app's shared store, so holding the context
/// itself would keep the app, and its database pool, alive for good: this holds the queue and the
/// shared store weakly, and a copy of the rest. A registered Loco worker that keeps the context
/// (Loco's `MailerWorker` does) keeps the app alive all the same, as it does under Loco's own
/// queues.
#[derive(Clone)]
pub struct AppRef {
    rest: AppContext,
    queue: Weak<Queue>,
    shared_store: Weak<SharedStore>,
}

impl AppRef {
    pub fn new(ctx: &AppContext, queue: &Arc<Queue>) -> Self {
        let mut rest = ctx.clone();
        rest.queue_provider = None;
        rest.shared_store = Arc::default();
        Self {
            rest,
            queue: Arc::downgrade(queue),
            shared_store: Arc::downgrade(&ctx.shared_store),
        }
    }

    /// The context, while the app is running.
    pub fn upgrade(&self) -> Option<AppContext> {
        let mut ctx = self.rest.clone();
        ctx.queue_provider = Some(self.queue.upgrade()?);
        ctx.shared_store = self.shared_store.upgrade()?;
        Some(ctx)
    }
}
