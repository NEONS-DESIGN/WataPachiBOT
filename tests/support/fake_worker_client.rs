//! Resolver の試験用の偽 WorkerClient と偽 StreamLength。
//! - 応答は呼び出し順に取り出す。記録した要求で呼び出し回数と内容を確かめる

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde_json::Value;
use watapachi_bot::domain::{Priority, ResolveError};
use watapachi_bot::resolver::cached::StreamLength;
use watapachi_bot::resolver::pool::WorkerClient;
use watapachi_bot::resolver::protocol::WorkerRequest;
use watapachi_bot::resolver::single_flight::DispatchMark;

/// 用意した応答を順に返す WorkerClient。
pub struct FakeWorkerClient {
	replies: Mutex<VecDeque<Result<Value, ResolveError>>>,
	requests: Mutex<Vec<WorkerRequest>>,
	/// 応答を返すまでの待ち (同時の要求を重ねる試験のため)。既定は 0
	delay: Mutex<Duration>,
	/// 印つきの要求 (`submit_tracked`) で、待ちの前に印を立てるか (ワーカーへ渡ったことにする)。既定は立てない
	marks_dispatch: AtomicBool,
	/// 印つきで受けた要求の数
	tracked: AtomicUsize,
	/// `warm_idle` が呼ばれた回数
	warms: AtomicUsize,
}

impl FakeWorkerClient {
	/// 応答を並べて作る。足りなくなったら `Unavailable` を返す。
	pub fn new(replies: Vec<Result<Value, ResolveError>>) -> Self {
		Self {
			replies: Mutex::new(replies.into()),
			requests: Mutex::new(Vec::new()),
			delay: Mutex::new(Duration::ZERO),
			marks_dispatch: AtomicBool::new(false),
			tracked: AtomicUsize::new(0),
			warms: AtomicUsize::new(0),
		}
	}

	/// 印つきの要求で、すぐワーカーへ渡ったことにして印を立てるかを決める。
	pub fn set_marks_dispatch(&self, marks: bool) {
		self.marks_dispatch.store(marks, Ordering::SeqCst);
	}

	/// 印つきで受けた要求の数。
	pub fn tracked(&self) -> usize {
		self.tracked.load(Ordering::SeqCst)
	}

	/// `warm_idle` が呼ばれた回数。
	pub fn warms(&self) -> usize {
		self.warms.load(Ordering::SeqCst)
	}

	/// 応答を返すまでの待ちを決める。
	pub fn set_delay(&self, delay: Duration) {
		*self.delay.lock().unwrap() = delay;
	}

	/// これまでに受けた要求。
	pub fn requests(&self) -> Vec<WorkerRequest> {
		self.requests.lock().unwrap().clone()
	}
}

#[async_trait]
impl WorkerClient for FakeWorkerClient {
	async fn submit(
		&self,
		request: WorkerRequest,
		_priority: Priority,
	) -> Result<Value, ResolveError> {
		self.requests.lock().unwrap().push(request);
		let delay = *self.delay.lock().unwrap();
		if !delay.is_zero() {
			tokio::time::sleep(delay).await;
		}
		self.replies
			.lock()
			.unwrap()
			.pop_front()
			.unwrap_or(Err(ResolveError::Unavailable))
	}

	async fn submit_tracked(
		&self,
		request: WorkerRequest,
		priority: Priority,
		dispatched: DispatchMark,
	) -> Result<Value, ResolveError> {
		self.tracked.fetch_add(1, Ordering::SeqCst);
		if self.marks_dispatch.load(Ordering::SeqCst) {
			dispatched.set(true);
		}
		self.submit(request, priority).await
	}

	fn warm_idle(&self) {
		self.warms.fetch_add(1, Ordering::SeqCst);
	}
}

/// 固定の長さを返し、呼ばれた回数を数える StreamLength。
pub struct FakeLength {
	pub size: u64,
	pub calls: AtomicUsize,
	/// 最後に呼ばれた時刻 (UNIX ミリ秒)。呼ばれていなければ 0
	pub last_called_ms: AtomicI64,
}

impl FakeLength {
	pub fn new(size: u64) -> Self {
		Self {
			size,
			calls: AtomicUsize::new(0),
			last_called_ms: AtomicI64::new(0),
		}
	}

	pub fn calls(&self) -> usize {
		self.calls.load(Ordering::SeqCst)
	}

	/// 最後に呼ばれた時刻 (UNIX ミリ秒)。
	pub fn last_called_ms(&self) -> i64 {
		self.last_called_ms.load(Ordering::SeqCst)
	}
}

#[async_trait]
impl StreamLength for FakeLength {
	async fn length(
		&self,
		_url: &str,
		_headers: &BTreeMap<String, String>,
	) -> Result<u64, ResolveError> {
		self.calls.fetch_add(1, Ordering::SeqCst);
		let now_ms = SystemTime::now()
			.duration_since(UNIX_EPOCH)
			.map(|elapsed| elapsed.as_millis() as i64)
			.unwrap_or(0);
		self.last_called_ms.store(now_ms, Ordering::SeqCst);
		Ok(self.size)
	}
}
