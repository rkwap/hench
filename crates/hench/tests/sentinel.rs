//! Redis Sentinel (`redis+sentinel://` URLs, Sidekiq's `sentinels:` configuration), against a
//! real primary, replica and sentinel (`redis-server --sentinel`): clients and workers find
//! the primary through the sentinel, and follow it when a failover moves it.

mod support;

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::time::Duration;

use hench::batch::Batch;
use hench::prelude::*;
use hench::test_util::TestRedis;
use hench::{Error, Hench, RedisConfig, redis_rs};
use support::*;

/// How long a sentinel may take to see a replica or to fail over.
const SENTINEL_WAIT: Duration = Duration::from_secs(30);

/// A `redis-server` process, killed when dropped.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn redis_server() -> PathBuf {
    std::env::var_os("HENCH_REDIS_SERVER").map_or_else(|| "redis-server".into(), PathBuf::from)
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn spawn(dir: &Path, args: &[&str]) -> Server {
    Server(
        Command::new(redis_server())
            .args(args)
            .current_dir(dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("redis-server"),
    )
}

/// A plain Redis server on `port` (`--replicaof` arguments may follow).
fn redis_on(dir: &Path, port: u16, extra: &[&str]) -> Server {
    let port = port.to_string();
    let mut args = vec![
        "--port",
        port.as_str(),
        "--bind",
        "127.0.0.1",
        "--save",
        "",
        "--appendonly",
        "no",
    ];
    args.extend_from_slice(extra);
    spawn(dir, &args)
}

async fn query<T: redis_rs::FromRedisValue>(
    port: u16,
    command: &redis_rs::Cmd,
) -> redis_rs::RedisResult<T> {
    let client = redis_rs::Client::open(format!("redis://127.0.0.1:{port}"))?;
    let mut conn = client.get_multiplexed_async_connection().await?;
    command.query_async(&mut conn).await
}

/// A field of the server's `INFO replication`.
async fn replication(port: u16, field: &str) -> Option<String> {
    let info: String = query(port, redis_rs::cmd("INFO").arg("replication"))
        .await
        .ok()?;
    info.lines()
        .find_map(|line| line.strip_prefix(&format!("{field}:")))
        .map(|value| value.trim().to_owned())
}

/// The port of the primary the sentinel on `port` names.
async fn named_primary(port: u16) -> Option<u16> {
    let addr: Vec<String> = query(
        port,
        redis_rs::cmd("SENTINEL")
            .arg("GET-MASTER-ADDR-BY-NAME")
            .arg("mymaster"),
    )
    .await
    .ok()?;
    addr.get(1)?.parse().ok()
}

/// A sentinel reduced to what the pool asks: it names the server at `127.0.0.1:primary` as the
/// primary of any service, or answers nothing while that is 0.
struct FakeSentinel {
    server: FakeServer,
    primary: Arc<AtomicU16>,
    /// Connections that sent something: one per question.
    asked: Arc<AtomicUsize>,
}

impl FakeSentinel {
    async fn start() -> Self {
        let (primary, asked) = (Arc::new(AtomicU16::new(0)), Arc::new(AtomicUsize::new(0)));
        let (named, count) = (primary.clone(), asked.clone());
        let server = FakeServer::start(move |connection, command| {
            count.fetch_max(connection + 1, Ordering::SeqCst);
            let port = named.load(Ordering::SeqCst).to_string();
            match (port.as_str(), command) {
                ("0", _) => None,
                (_, "SENTINEL") => Some(format!(
                    "*2\r\n$9\r\n127.0.0.1\r\n${}\r\n{port}\r\n",
                    port.len()
                )),
                _ => Some("+OK\r\n".to_owned()),
            }
        })
        .await;
        Self {
            server,
            primary,
            asked,
        }
    }

    /// Names the server behind `proxy`.
    fn name(&self, proxy: &Proxy) {
        let port = proxy.url().rsplit(':').next().unwrap().parse().unwrap();
        self.primary.store(port, Ordering::SeqCst);
    }

    /// A pool of this sentinel's service, with short timeouts.
    fn config(&self) -> RedisConfig {
        config_of(&[self])
    }
}

/// A pool of the service of `sentinels`, asked in this order, with short timeouts.
fn config_of(sentinels: &[&FakeSentinel]) -> RedisConfig {
    let hosts: Vec<String> = sentinels
        .iter()
        .map(|sentinel| format!("127.0.0.1:{}", sentinel.server.port()))
        .collect();
    RedisConfig::new(format!("redis+sentinel://{}/mymaster", hosts.join(",")))
        .connection_timeout(Duration::from_millis(200))
        .response_timeout(Duration::from_millis(200))
        .reconnect_retries(0)
}

/// The primary's host dies (nothing answers, and no connection is closed): a process that only
/// pushes follows the sentinel to the new primary.
#[tokio::test]
async fn clients_follow_the_primary_when_the_old_one_goes_silent() {
    let (old, new) = (TestRedis::start().await, TestRedis::start().await);
    let old_proxy = Proxy::start(old.socket_path()).await;
    let new_proxy = Proxy::start(new.socket_path()).await;
    let sentinel = FakeSentinel::start().await;
    sentinel.name(&old_proxy);
    let pool = RedisPool::lazy(sentinel.config()).unwrap();
    let client = Client::new(pool);
    wait_for("a push to the old primary", WAIT, || async {
        Echo::perform_async(&client, ("before".into(),))
            .await
            .is_ok()
    })
    .await;
    old_proxy.set_partitioned(true);
    old_proxy.silence_open_connections();
    sentinel.name(&new_proxy);
    wait_for("a push to the new primary", WAIT, || async {
        Echo::perform_async(&client, ("after".into(),))
            .await
            .is_ok()
    })
    .await;
    assert!(queue_size(&new.pool().await, "default").await >= 1);
}

/// What a process that is not a worker writes, in ways that report errors one by one inside a
/// single reply: the jobs of a unique push, the releases of locks, the deletions of a batch's
/// descendants.
const WRITES: [&str; 4] = ["unique push", "unique bulk push", "release", "batch delete"];

/// The batch deleted.
const ROOT: &str = "00000000000000000000000a";

/// What a demoted primary could answer from old data: that a job is a duplicate, that a limit is
/// reached.
const ANSWERS: [&str; 2] = ["unique push over an old lock", "limit reached before"];

/// Prepares and then runs one of the [`WRITES`] or [`ANSWERS`] with `client`: `true` if it was
/// done.
async fn write(client: &Client, what: &str, prepare: bool) -> hench::Result<bool> {
    let api = hench::api::Api::from_client(client.clone());
    let unique = |jid: &str, arg: &str| {
        let mut job = JobPayload::new("Mail", vec![arg.into()]);
        job.jid = jid.to_owned();
        job.unique = Some(Unique::new(Duration::from_secs(60)).into());
        job
    };
    match (what, prepare) {
        ("unique push", false) => Ok(client.push(unique("a", "x")).await?.is_some()),
        ("unique bulk push", false) => {
            let bulk = BulkPush::from_template(unique("", ""), vec![vec!["x".into()]; 1]);
            Ok(client.push_bulk(bulk).await?[0].is_some())
        }
        ("unique push over an old lock", true) | ("release", true) => {
            Ok(client.push(unique("held", "x")).await?.is_some())
        }
        ("unique push over an old lock", false) => {
            Ok(client.push(unique("new", "x")).await?.is_some())
        }
        ("limit reached before", _) => {
            let limiter = Limiter::window("mail", 1, Duration::from_secs(600));
            Ok(limiter.try_acquire(client.redis()).await.is_ok())
        }
        ("release", false) => {
            let digest = hench::unique::digest("Mail", Some("default"), &["x"].into())?;
            api.unique_locks().force_release(&digest).await
        }
        ("batch delete", true) => {
            let root = Batch::with_bid(client, ROOT)?;
            root.jobs(|jobs| async move {
                Batch::with_bid(&jobs, "00000000000000000000000b")?
                    .commit()
                    .await?;
                Ok::<_, Error>(true)
            })
            .await
            .map(|committed| committed.value)
        }
        ("batch delete", false) => api.batches().delete(ROOT, true).await,
        _ => Ok(client.redis().ping().await.is_ok()),
    }
}

/// A demoted primary keeps the connections it has and refuses their writes (`READONLY`): the
/// first refusal sends a process to the sentinels, and what it asked to the new primary.
#[tokio::test]
async fn what_a_demoted_primary_refuses_goes_to_the_new_one() {
    for what in WRITES.into_iter().chain(ANSWERS) {
        let (old, new) = (TestRedis::start().await, TestRedis::start().await);
        let old_proxy = Proxy::start(old.socket_path()).await;
        let new_proxy = Proxy::start(new.socket_path()).await;
        let sentinel = FakeSentinel::start().await;
        sentinel.name(&old_proxy);
        let pool = RedisPool::from_config(sentinel.config()).await.unwrap();
        let client = Client::new(pool);
        assert!(write(&client, what, true).await.unwrap(), "{what}");
        if WRITES.contains(&what) {
            assert!(write(&new.client().await, what, true).await.unwrap());
        }
        let demote = redis_cmd!("REPLICAOF", "127.0.0.1", 1);
        let () = cmd(&old.pool().await, &demote).await;
        sentinel.name(&new_proxy);
        let done = write(&client, what, false).await;
        assert!(matches!(done, Ok(true)), "{what}: {done:?}");
    }
}

/// The same when the primary dies with the first sentinel on its host, and every caller gives up
/// before the lookup is past that one (as a health check does): the lookup goes on without them.
#[tokio::test]
async fn callers_that_give_up_early_follow_the_primary_too() {
    let (old, new) = (TestRedis::start().await, TestRedis::start().await);
    let old_proxy = Proxy::start(old.socket_path()).await;
    let new_proxy = Proxy::start(new.socket_path()).await;
    let (beside, other) = (FakeSentinel::start().await, FakeSentinel::start().await);
    beside.name(&old_proxy);
    let config = config_of(&[&beside, &other]);
    let pool = RedisPool::from_config(config).await.unwrap();
    old_proxy.set_partitioned(true);
    old_proxy.silence_open_connections();
    beside.primary.store(0, Ordering::SeqCst);
    other.name(&new_proxy);
    wait_for("an answer in time", WAIT, || async {
        let answer = tokio::time::timeout(Duration::from_millis(100), pool.ping()).await;
        answer.is_ok_and(|answer| answer.is_ok())
    })
    .await;
}

/// Callers that wait for a lookup under way share its failure: while no sentinel answers, they
/// fail together instead of asking one after the other.
#[tokio::test]
async fn a_failed_lookup_is_shared_by_the_callers_waiting_for_it() {
    let sentinel = FakeSentinel::start().await;
    let pool = RedisPool::lazy(sentinel.config()).unwrap();
    // Polled in turn: the first one asks, and the others wait for it.
    let results = futures::future::join_all((0..10).map(|_| pool.conn())).await;
    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(Error::Redis(error))
            if error.is_timeout())),
        "{:?}",
        results.iter().map(|r| r.as_ref().err()).collect::<Vec<_>>()
    );
    assert_eq!(sentinel.asked.load(Ordering::SeqCst), 1);
    // A later caller asks again.
    assert!(pool.conn().await.is_err());
    assert_eq!(sentinel.asked.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_and_workers_follow_the_primary_through_a_failover() {
    init_logging();
    let dir = tempfile::tempdir().unwrap();
    let (first, second, watcher) = (free_port(), free_port(), free_port());
    let first_port = first.to_string();
    let _first = redis_on(dir.path(), first, &[]);
    let _second = redis_on(
        dir.path(),
        second,
        &["--replicaof", "127.0.0.1", first_port.as_str()],
    );
    wait_for("the replication", WAIT, || async {
        replication(second, "master_link_status").await.as_deref() == Some("up")
    })
    .await;
    std::fs::write(
        dir.path().join("sentinel.conf"),
        format!(
            "port {watcher}\nbind 127.0.0.1\ndir {}\n\
             sentinel monitor mymaster 127.0.0.1 {first} 1\n\
             sentinel down-after-milliseconds mymaster 1000\n\
             sentinel failover-timeout mymaster 5000\n",
            dir.path().display()
        ),
    )
    .unwrap();
    let _sentinel = spawn(dir.path(), &["sentinel.conf", "--sentinel"]);
    wait_for("the sentinel to see the replica", SENTINEL_WAIT, || async {
        let replicas: redis_rs::RedisResult<Vec<redis_rs::Value>> = query(
            watcher,
            redis_rs::cmd("SENTINEL").arg("REPLICAS").arg("mymaster"),
        )
        .await;
        replicas.is_ok_and(|replicas| replicas.len() == 1)
    })
    .await;

    let config = RedisConfig::new(format!(
        "redis+sentinel://127.0.0.1:{watcher},127.0.0.1:{}/mymaster",
        free_port()
    ))
    .connection_timeout(Duration::from_secs(2))
    .reconnect_retries(2);
    // A wrong service name fails at once, saying so.
    let unknown = RedisConfig::new(format!("redis+sentinel://127.0.0.1:{watcher}/nosuch"))
        .reconnect_retries(2);
    let result = RedisPool::from_config(unknown).await;
    assert!(
        matches!(&result, Err(Error::Redis(error))
            if error.to_string().contains("no sentinel monitors") && error.to_string().contains("nosuch")),
        "{result:?}"
    );

    let runs = Arc::new(Runs::default());
    let hench = Hench::builder()
        .redis(RedisPool::from_config(config.clone()).await.unwrap())
        .heartbeat_interval(Duration::from_millis(100))
        .poll_interval_average(Duration::from_millis(100))
        .fetch_timeout(Duration::from_millis(100))
        .systemd(false)
        .auto_register(false)
        .register(Echo)
        .data_arc(runs.clone())
        .build()
        .await
        .unwrap();
    let launcher = hench.start().await.unwrap();
    let client = Client::new(RedisPool::from_config(config).await.unwrap());
    Echo::perform_async(&client, ("before".into(),))
        .await
        .unwrap();
    runs.wait_for(1).await;

    // The sentinel promotes the replica (once it has heard from it: until then it has no
    // replica it trusts, NOGOODSLAVE). It reconfigures the old primary as the new one's
    // replica soon after; the test does it at once.
    wait_for(
        "the sentinel to start a failover",
        SENTINEL_WAIT,
        || async {
            let started: redis_rs::RedisResult<String> = query(
                watcher,
                redis_rs::cmd("SENTINEL").arg("FAILOVER").arg("mymaster"),
            )
            .await;
            if started.is_err() {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            started.is_ok()
        },
    )
    .await;
    wait_for(
        "the sentinel to name the new primary",
        SENTINEL_WAIT,
        || async { named_primary(watcher).await == Some(second) },
    )
    .await;
    let _: String = query(
        first,
        redis_rs::cmd("REPLICAOF").arg("127.0.0.1").arg(second),
    )
    .await
    .unwrap();

    // The old primary refuses the client's next push (READONLY): the client asks the
    // sentinel again and pushes to the new primary.
    for i in 0..3 {
        Echo::perform_async(&client, (format!("after {i}"),))
            .await
            .unwrap();
    }
    // The workers follow too: they run the jobs pushed to the new primary...
    wait_for(
        "the jobs pushed after the failover",
        SENTINEL_WAIT,
        || async { (0..3).all(|i| runs.count(&format!("after {i}")) == 1) },
    )
    .await;
    // ...and beat there.
    let beat = || async {
        let beat: Option<String> = query(
            second,
            redis_rs::cmd("HGET").arg(launcher.identity()).arg("beat"),
        )
        .await
        .ok()
        .flatten();
        beat.and_then(|beat| beat.parse::<f64>().ok())
    };
    let seen = beat().await.unwrap_or_default();
    wait_for("a heartbeat on the new primary", WAIT, || async {
        beat().await.is_some_and(|beat| beat > seen)
    })
    .await;
    launcher.stop().await.unwrap();
    assert_eq!(runs.len(), 4);
}
