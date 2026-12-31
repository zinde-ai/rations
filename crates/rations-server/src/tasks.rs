//! The tasks that run in the background for as long as the server does. None of them ends by
//! itself, and without one the server looks healthy but does no more elections, replication or
//! uploads: [`serve_watched`] stops it then, and Kubernetes restarts the pod.

use std::error::Error;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use rations_server::{serve, Node};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::{AbortHandle, JoinHandle};

/// The longest that a stopping server waits for open connections once it has handed over. A
/// connection whose peer fell silent never closes.
const CONNECTIONS_MAX: Duration = Duration::from_secs(5);

/// The longest that [`end_election`] waits.
const ELECTION_END_MAX: Duration = Duration::from_secs(1);

/// Stops the election loop, so that it does not renew (or take) the lease after its release.
pub(crate) async fn end_election(election: AbortHandle) {
    election.abort();
    let ended = async {
        while !election.is_finished() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let _ = tokio::time::timeout(ELECTION_END_MAX, ended).await;
}

/// The background tasks of the server, each with the name that the log gives it.
#[derive(Default)]
pub(crate) struct Tasks(Vec<(&'static str, JoinHandle<()>)>);

impl Tasks {
    /// Starts a task that is to run until it is aborted.
    pub(crate) fn spawn(
        &mut self,
        name: &'static str,
        task: impl Future<Output = ()> + Send + 'static,
    ) -> AbortHandle {
        let task = tokio::spawn(task);
        let abort = task.abort_handle();
        self.0.push((name, task));
        abort
    }

    /// Waits until a task ends or panics, and says which and why. A task that was aborted is not
    /// lost; if no other is left, this never completes.
    async fn lost(&mut self) -> String {
        while !self.0.is_empty() {
            let running = self.0.iter_mut().map(|(_, task)| task);
            let (ended, index, _) = futures::future::select_all(running).await;
            let (name, _) = self.0.swap_remove(index);
            match ended {
                Ok(()) => return format!("the background task `{name}` ended"),
                Err(e) if e.is_cancelled() => {}
                Err(e) => return format!("the background task `{name}` failed: {e}"),
            }
        }
        std::future::pending().await
    }
}

/// Serves `node` on `listener` until `stop` completes or one of `tasks` is lost. Either way
/// `hand_over` runs before the server stops, and the tasks are aborted after it has. A lost task is
/// logged at once and is the error returned.
///
/// The final snapshot comes after this, and Kubernetes kills the pod when its grace period ends, so
/// every wait of a stop has a limit. They add up to 15 s at most:
///
/// | Wait | At most |
/// |---|---|
/// | the election loop ends ([`end_election`]) | 1 s |
/// | a running promotion ends ([`ROLE_MAX`](rations_server::ROLE_MAX)) | 2 s |
/// | the writes in progress end and the replicas get the last entries ([`DRAIN_MAX`](rations_server::DRAIN_MAX)) | 2 s |
/// | the lease is released ([`RELEASE_MAX`](rations_server::RELEASE_MAX)) | 5 s |
/// | open connections end ([`CONNECTIONS_MAX`]) | 5 s |
pub(crate) async fn serve_watched(
    node: Arc<Node>,
    listener: TcpListener,
    mut tasks: Tasks,
    stop: impl Future<Output = ()> + Send + 'static,
    hand_over: impl Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn Error>> {
    let aborts: Vec<_> = tasks
        .0
        .iter()
        .map(|(_, task)| task.abort_handle())
        .collect();
    let (tell, mut told) = oneshot::channel();
    let shutdown = async move {
        let lost = tokio::select! {
            // A stop that was asked for is no failure, whatever ends at the same time.
            biased;
            () = stop => None,
            why = tasks.lost() => Some(why),
        };
        if let Some(why) = &lost {
            eprintln!("rations-server: {why}; stopping");
        }
        hand_over.await;
        // The receiver lives until the server has stopped.
        let _ = tell.send(lost);
    };
    let mut lost = None;
    let drained_too_long = async {
        match (&mut told).await {
            Ok(why) => lost = why,
            // The server ended by itself.
            Err(_) => std::future::pending().await,
        }
        tokio::time::sleep(CONNECTIONS_MAX).await;
    };
    let result = tokio::select! {
        result = serve(node, listener, shutdown) => result,
        () = drained_too_long => {
            eprintln!("rations-server: connections are still open; stopping without them");
            Ok(())
        }
    };
    for task in aborts {
        task.abort();
    }
    result?;
    // `None` is told if the stop was asked for. If the server stopped at once, the reason may
    // still be unread.
    match lost.or_else(|| told.try_recv().ok().flatten()) {
        Some(why) => Err(why.into()),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use rations::db::{Config, Database};
    use tokio::net::TcpStream;

    use super::*;

    const LONG: Duration = Duration::from_secs(20);

    #[tokio::test]
    async fn a_task_that_ends_or_panics_is_named() {
        let mut tasks = Tasks::default();
        tasks.spawn("runs", std::future::pending());
        tasks.spawn("ends", async {});
        let why = tokio::time::timeout(LONG, tasks.lost()).await.unwrap();
        assert_eq!(why, "the background task `ends` ended");
        tasks.spawn("panics", async { panic!("out of luck") });
        let why = tokio::time::timeout(LONG, tasks.lost()).await.unwrap();
        assert!(why.contains("`panics` failed"), "{why}");
        assert!(why.contains("out of luck"), "{why}");
    }

    #[tokio::test]
    async fn a_stop_is_no_failure() {
        let mut tasks = Tasks::default();
        for name in ["one", "two"] {
            tasks.spawn(name, std::future::pending()).abort();
        }
        let lost = tokio::time::timeout(Duration::from_millis(200), tasks.lost()).await;
        assert!(lost.is_err(), "{lost:?}");

        let mut tasks = Tasks::default();
        let election = tasks.spawn("election", std::future::pending());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hand_over = async move { election.abort() };
        let served = serve_watched(node(), listener, tasks, async {}, hand_over);
        let result = tokio::time::timeout(LONG, served).await.unwrap();
        assert!(result.is_ok(), "{result:?}");
    }

    #[tokio::test]
    async fn a_lost_task_stops_the_server_with_an_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (fail, failing) = oneshot::channel::<()>();
        let mut tasks = Tasks::default();
        tasks.spawn("sink", async move {
            let _ = failing.await;
            panic!("out of luck");
        });
        let other = tasks.spawn("election", std::future::pending());
        let handed_over = Arc::new(AtomicBool::new(false));
        let done = Arc::clone(&handed_over);
        let hand_over = async move { done.store(true, Ordering::SeqCst) };
        let served = serve_watched(node(), listener, tasks, std::future::pending(), hand_over);
        let client = async {
            // It serves until the task fails.
            drop(TcpStream::connect(addr).await.unwrap());
            fail.send(()).unwrap();
        };
        let both = async { tokio::join!(served, client).0 };
        let result = tokio::time::timeout(LONG, both).await.unwrap();
        let why = result.unwrap_err().to_string();
        assert!(why.contains("`sink`"), "{why}");
        assert!(handed_over.load(Ordering::SeqCst));
        assert!(TcpStream::connect(addr).await.is_err());
        while !other.is_finished() {
            tokio::task::yield_now().await;
        }
    }

    /// Serves with a task that fails once `client` has connected, which stays connected.
    async fn stops_in_spite_of<T>(client: impl Future<Output = T>, listener: TcpListener) {
        let (fail, failing) = oneshot::channel::<()>();
        let mut tasks = Tasks::default();
        tasks.spawn("sink", async move {
            let _ = failing.await;
        });
        let served = serve_watched(
            node(),
            listener,
            tasks,
            std::future::pending(),
            std::future::ready(()),
        );
        let client = async {
            let connection = client.await;
            // The server has taken the connection.
            tokio::time::sleep(Duration::from_millis(200)).await;
            fail.send(()).unwrap();
            connection
        };
        let both = async { tokio::join!(served, client) };
        let (result, _connection) = tokio::time::timeout(LONG, both)
            .await
            .expect("the server hangs on an open connection");
        assert!(result.unwrap_err().to_string().contains("`sink` ended"));
    }

    #[tokio::test]
    async fn a_lost_task_stops_the_server_with_a_grpc_client_connected() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let client = async {
            rations_server::pb::admin_client::AdminClient::connect(url)
                .await
                .unwrap()
        };
        stops_in_spite_of(client, listener).await;
    }

    /// A peer that connected and then fell silent, like a pod whose network is gone.
    #[tokio::test]
    async fn a_lost_task_stops_the_server_with_a_silent_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = async { TcpStream::connect(addr).await.unwrap() };
        stops_in_spite_of(client, listener).await;
    }

    #[tokio::test]
    async fn an_asked_stop_does_not_wait_for_a_silent_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let stopped = async move { stopped.await.unwrap() };
        let ready = std::future::ready(());
        let served = serve_watched(node(), listener, Tasks::default(), stopped, ready);
        let client = async {
            let connection = TcpStream::connect(addr).await.unwrap();
            // The server has taken the connection.
            tokio::time::sleep(Duration::from_millis(200)).await;
            stop.send(()).unwrap();
            connection
        };
        let both = async { tokio::join!(served, client) };
        let (result, _connection) = tokio::time::timeout(LONG, both)
            .await
            .expect("the server hangs on an open connection");
        assert!(result.is_ok(), "{result:?}");
    }

    /// Half of the 30 s that the chart gives; the rest is for the final snapshot.
    #[test]
    fn the_waits_of_a_stop_fit_the_grace_period() {
        use rations_server::{DRAIN_MAX, RELEASE_MAX, ROLE_MAX};
        let waits = ELECTION_END_MAX + ROLE_MAX + DRAIN_MAX + RELEASE_MAX + CONNECTIONS_MAX;
        assert!(waits <= Duration::from_secs(15), "{waits:?}");
    }

    #[tokio::test]
    async fn a_task_lost_before_the_server_serves_is_an_error() {
        let mut tasks = Tasks::default();
        let task = tasks.spawn("early", async { panic!("at once") });
        while !task.is_finished() {
            tokio::task::yield_now().await;
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ready = std::future::ready(());
        let served = serve_watched(node(), listener, tasks, std::future::pending(), ready);
        let result = tokio::time::timeout(LONG, served).await.unwrap();
        assert!(result.unwrap_err().to_string().contains("`early` failed"));
    }

    /// Tasks that end because of the stop, while the lease is handed over, are no failure.
    #[tokio::test]
    async fn a_task_lost_during_an_asked_stop_is_no_failure() {
        let (fail, failing) = oneshot::channel::<()>();
        let mut tasks = Tasks::default();
        let task = tasks.spawn("late", async move {
            let _ = failing.await;
            panic!("while stopping");
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hand_over = async move {
            fail.send(()).unwrap();
            while !task.is_finished() {
                tokio::task::yield_now().await;
            }
        };
        let served = serve_watched(node(), listener, tasks, async {}, hand_over);
        let result = tokio::time::timeout(LONG, served).await.unwrap();
        assert!(result.is_ok(), "{result:?}");
    }

    fn node() -> Arc<Node> {
        Arc::new(Node::new(Database::new(Config::default()), "a"))
    }
}
