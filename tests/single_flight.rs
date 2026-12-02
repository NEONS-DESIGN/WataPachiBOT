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
				.run("k", Priority::Interactive, || async {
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
				.run("k", Priority::Interactive, || async {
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
		flights.run("k", Priority::Prefetch, || async { 1 }).await,
		1
	);
	assert_eq!(flights.in_flight(), 0);
	assert_eq!(
		flights.run("k", Priority::Prefetch, || async { 2 }).await,
		2
	);
}
