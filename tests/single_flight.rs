//! 同じ鍵の同時の処理をまとめる表 (`SingleFlight`) の試験。

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use watapachi_bot::domain::Priority;
use watapachi_bot::resolver::single_flight::SingleFlight;

/// 処理を重ねるための待ち。
const WORK: Duration = Duration::from_millis(300);
/// 合流させる前の待ち (1 つ目が処理中になってから)。
const JOIN_AFTER: Duration = Duration::from_millis(50);

/// 処理していた側が取り消されたら、合流していた要求は自分で処理し直し、表は空に戻ること。
#[tokio::test]
async fn joiner_runs_itself_when_leader_is_cancelled() {
	let flights: Arc<SingleFlight<&str, u32>> = Arc::new(SingleFlight::new());
	let calls = Arc::new(AtomicUsize::new(0));

	let leader = {
		let flights = Arc::clone(&flights);
		let calls = Arc::clone(&calls);
		tokio::spawn(async move {
			flights
				.run("k", Priority::Interactive, |_| async {
					calls.fetch_add(1, Ordering::SeqCst);
					tokio::time::sleep(WORK).await;
					1
				})
				.await
		})
	};
	tokio::time::sleep(JOIN_AFTER).await;
	let joiner = {
		let flights = Arc::clone(&flights);
		let calls = Arc::clone(&calls);
		tokio::spawn(async move {
			flights
				.run("k", Priority::Interactive, |_| async {
					calls.fetch_add(1, Ordering::SeqCst);
					2
				})
				.await
		})
	};
	tokio::time::sleep(JOIN_AFTER).await;
	leader.abort();
	assert_eq!(joiner.await.expect("タスク"), 2, "自分で処理し直す");
	assert_eq!(calls.load(Ordering::SeqCst), 2);
	assert_eq!(flights.in_flight(), 0);
}

/// 終わった後は表から外れ、次の要求は新しく処理すること。
#[tokio::test]
async fn finished_flight_is_removed() {
	let flights: SingleFlight<&str, u32> = SingleFlight::new();
	assert_eq!(
		flights.run("k", Priority::Prefetch, |_| async { 1 }).await,
		1
	);
	assert_eq!(flights.in_flight(), 0);
	assert_eq!(
		flights.run("k", Priority::Prefetch, |_| async { 2 }).await,
		2
	);
}

/// 同じ鍵の要求が同時に来ても、処理するのは 1 つだけで、残りは合流すること。
///
/// - 合流の確かめと登録を別々のロックで行うと、同時に来た要求がどちらも処理する側になりうる
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn simultaneous_requests_run_the_work_once() {
	/// 同時に投げる要求の数。
	const REQUESTS: usize = 32;
	let flights: Arc<SingleFlight<&str, u32>> = Arc::new(SingleFlight::new());
	let calls = Arc::new(AtomicUsize::new(0));
	let start = Arc::new(tokio::sync::Barrier::new(REQUESTS));
	let tasks: Vec<_> = (0..REQUESTS)
		.map(|_| {
			let flights = Arc::clone(&flights);
			let calls = Arc::clone(&calls);
			let start = Arc::clone(&start);
			tokio::spawn(async move {
				start.wait().await;
				flights
					.run("k", Priority::Interactive, |_| async {
						calls.fetch_add(1, Ordering::SeqCst);
						tokio::time::sleep(WORK).await;
						7
					})
					.await
			})
		})
		.collect();
	for task in tasks {
		assert_eq!(task.await.expect("タスク"), 7);
	}
	assert_eq!(calls.load(Ordering::SeqCst), 1, "処理は 1 回だけ");
	assert_eq!(flights.in_flight(), 0);
}

/// 先読みを処理中にし、印を立てるかを決める。印を立てた後に `ready` へ知らせ、`WORK` だけ待って `value` を返す。
fn spawn_prefetch(
	flights: &Arc<SingleFlight<&'static str, u32>>,
	calls: &Arc<AtomicUsize>,
	key: &'static str,
	dispatch: bool,
	value: u32,
) -> (
	tokio::task::JoinHandle<u32>,
	tokio::sync::oneshot::Receiver<()>,
) {
	let flights = Arc::clone(flights);
	let calls = Arc::clone(calls);
	let (ready, started) = tokio::sync::oneshot::channel::<()>();
	let task = tokio::spawn(async move {
		flights
			.run(key, Priority::Prefetch, |mark| async move {
				calls.fetch_add(1, Ordering::SeqCst);
				// プールが要求をワーカーへ渡すと印が立つ。渡さなければ待ち行列にいるのと同じ
				mark.set(dispatch);
				let _ = ready.send(());
				tokio::time::sleep(WORK).await;
				value
			})
			.await
	});
	(task, started)
}

/// 利用者の要求は、待ち行列にいる先読みには合流せずに自分で処理し、ワーカーで実行中の先読みには合流すること。
#[tokio::test]
async fn interactive_joins_a_prefetch_only_while_it_runs_on_a_worker() {
	let flights: Arc<SingleFlight<&str, u32>> = Arc::new(SingleFlight::new());
	let calls = Arc::new(AtomicUsize::new(0));

	// 待ち行列にいる先読み: 合流せずに自分で処理する
	let (queued, started) = spawn_prefetch(&flights, &calls, "queued", false, 1);
	started.await.expect("先読みが処理中になること");
	let own = flights
		.run("queued", Priority::Interactive, |_| async {
			calls.fetch_add(1, Ordering::SeqCst);
			2
		})
		.await;
	assert_eq!(own, 2);
	assert_eq!(calls.load(Ordering::SeqCst), 2);
	assert_eq!(queued.await.expect("タスク"), 1);

	// ワーカーで実行中の先読み: 合流して、その結果を使う
	let (running, started) = spawn_prefetch(&flights, &calls, "running", true, 3);
	started.await.expect("先読みが処理中になること");
	let joined = flights
		.run("running", Priority::Interactive, |_| async {
			calls.fetch_add(1, Ordering::SeqCst);
			4
		})
		.await;
	assert_eq!(joined, 3, "実行中の先読みの結果を使う");
	assert_eq!(calls.load(Ordering::SeqCst), 3, "新しく処理しない");
	assert_eq!(running.await.expect("タスク"), 3);
	assert_eq!(flights.in_flight(), 0);
}
