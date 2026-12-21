//! Options given through the fragments of a `macro_rules!` macro, which arrive in invisible
//! groups.
#![deny(warnings)]

use hench::{Job, JobContext, JobError, RetryOption};

macro_rules! literals {
    ($job:ident, $name:literal, $queue:literal, $retry:literal, $dead:literal, $lines:literal) => {
        #[hench::job(name = $name, queue = $queue, retry = $retry, dead = $dead,
                     backtrace = $lines, retry_queue = $queue, log_level = "warn")]
        async fn $job(_ctx: &JobContext) -> Result<(), JobError> {
            Ok(())
        }
    };
}

macro_rules! expressions {
    ($job:ident, $queue:expr, $tag:expr, $secs:expr, $until:expr, $throttle:expr) => {
        #[hench::job(queue = $queue, tags = [$tag, "fixed"], retry_for = $secs,
                     unique_for = $secs, unique_until = $until, throttle = $throttle)]
        async fn $job(_ctx: &JobContext) -> Result<(), JobError> {
            Ok(())
        }
    };
}

macro_rules! lists {
    ($job:ident, $tags:expr, $count:expr, $window:literal) => {
        #[hench::job(tags = $tags, throttle(concurrency = $count, window = $window))]
        async fn $job(_ctx: &JobContext) -> Result<(), JobError> {
            Ok(())
        }
    };
}

literals!(import, "Import", "low", 3, false, 10);
expressions!(export, "bulk", "exports", 600, "start", "api");
lists!(sync, ["a", "b"], 3, "100/1s");

fn main() {
    let options = import::options();
    assert_eq!(import::NAME, "Import");
    assert_eq!(options.queue.as_deref(), Some("low"));
    assert_eq!(options.retry_queue.as_deref(), Some("low"));
    assert_eq!(options.retry, Some(RetryOption::Count(3)));
    assert_eq!(options.dead, Some(false));

    let options = export::options();
    assert_eq!(options.queue.as_deref(), Some("bulk"));
    let tags = ["exports".to_owned(), "fixed".to_owned()];
    assert_eq!(options.tags.as_deref(), Some(&tags[..]));
    assert!(options.unique.is_some() && options.throttle.is_some());

    let options = sync::options();
    let tags = ["a".to_owned(), "b".to_owned()];
    assert_eq!(options.tags.as_deref(), Some(&tags[..]));
    assert!(sync::throttle().is_some());
}
