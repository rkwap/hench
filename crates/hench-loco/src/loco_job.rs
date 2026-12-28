//! [`LocoJob`]: a Loco `BackgroundWorker`, run by hench.

use futures::{FutureExt, future::BoxFuture};
use hench::{ErasedJob, Exhausted, JobContext, JobError, JobOptions, JobPayload, RetryIn};
use loco_rs::bgworker::JobHandler;
use serde_json::Value;

/// The error class a failing Loco worker's job records.
const LOCO_ERROR: &str = "loco_rs::Error";

/// A worker registered with Loco's `Queue::register`, run under its class name with hench's
/// default options. The queue comes with each job, from the worker's `queue()`.
pub struct LocoJob {
    name: String,
    handler: JobHandler,
}

impl LocoJob {
    pub fn new(name: String, handler: JobHandler) -> Self {
        Self { name, handler }
    }
}

impl ErasedJob for LocoJob {
    fn name(&self) -> &str {
        &self.name
    }

    fn job_options(&self) -> JobOptions {
        JobOptions::new()
    }

    /// Runs the worker with the job's one argument, its arguments.
    fn perform_json<'a>(
        &'a self,
        ctx: &'a JobContext,
        args: Vec<Value>,
    ) -> BoxFuture<'a, Result<(), JobError>> {
        let data = args.into_iter().next().unwrap_or(Value::Null);
        let run = (self.handler)(ctx.jid().to_string(), data);
        async move {
            run.await
                .map_err(|err| JobError::new(LOCO_ERROR, err.to_string()))
        }
        .boxed()
    }

    fn dyn_retry_in(&self, _count: u32, _error: &JobError, _job: &JobPayload) -> RetryIn {
        RetryIn::Default
    }

    fn dyn_retries_exhausted<'a>(
        &'a self,
        _job: &'a JobPayload,
        _error: &'a JobError,
    ) -> BoxFuture<'a, Exhausted> {
        async { Exhausted::Default }.boxed()
    }
}
