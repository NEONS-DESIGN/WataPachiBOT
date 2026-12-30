//! 管理画面に出す Bot の様子の読み取り口。
//! - 画面の処理から Gateway とワーカーの実物を切り離す (試験で差し替えるため)

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::time::Instant;

use crate::gateway::dispatcher::Dispatcher;
use crate::resolver::pool::{WorkerPool, WorkerState};
use crate::update::envs::EnvStore;

/// Bot の様子の読み取り口。
#[async_trait]
pub trait BotProbe: Send + Sync {
	/// Gateway につながっているか
	fn connected(&self) -> bool;
	/// コマンドを受け付けているか (起動の準備が終わったか)
	fn accepting(&self) -> bool;
	/// ワーカーごとの状態。得られなければ空
	async fn workers(&self) -> Vec<WorkerState>;
	/// 利用制限で止まっているなら、再開までの時間
	fn paused_for(&self) -> Option<Duration>;
	/// 今の環境の yt-dlp の版。分からなければ None
	fn yt_dlp_version(&self) -> Option<String>;
}

/// 動いている Bot の様子を読む。
pub struct LiveProbe {
	pub dispatcher: Arc<Dispatcher>,
	pub pool: Arc<WorkerPool>,
	/// ワーカーの環境の置き場
	pub envs: EnvStore,
}

#[async_trait]
impl BotProbe for LiveProbe {
	fn connected(&self) -> bool {
		self.dispatcher.is_connected()
	}

	fn accepting(&self) -> bool {
		self.dispatcher.is_accepting()
	}

	async fn workers(&self) -> Vec<WorkerState> {
		self.pool.worker_states().await
	}

	fn paused_for(&self) -> Option<Duration> {
		self.pool
			.paused_until()
			.map(|until| until.saturating_duration_since(Instant::now()))
	}

	fn yt_dlp_version(&self) -> Option<String> {
		self.envs
			.read_current()
			.ok()
			.flatten()
			.map(|record| record.yt_dlp_version)
	}
}
