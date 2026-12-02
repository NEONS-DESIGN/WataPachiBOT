//! 参加に使う Songbird の操作 (`CallPort`) と、その本番の実装 (`SongbirdPort`)。
//!
//! - `SongbirdBackend::connect` は Call の取得・参加・削除・チャンネルの確かめをこの口を通して行う
//! - 試験は口を差し替え、参加の前後に起きることを作る
//! - 上限時間は呼び出し側 (`connect`) が付ける

use std::sync::Arc;

use async_trait::async_trait;
use songbird::error::JoinError;
use songbird::{Call, Songbird};
use tokio::sync::Mutex;

use crate::audio::backend::AudioError;
use crate::domain::{ChannelId, GuildId};

/// 参加に使う Songbird の操作。
///
/// 呼び出し方:
/// ```ignore
/// let call = port.call(guild);
/// port.join(&call, channel).await?;
/// let observed = port.current_channel(&call).await;
/// ```
#[async_trait]
pub trait CallPort: Send + Sync {
	/// サーバーの Call を返す。無ければ作る。
	///
	/// # 引数
	/// - `guild`: サーバー
	///
	/// # 戻り値
	/// サーバーの Call
	///
	/// # 例
	/// `let call = port.call(guild);`
	fn call(&self, guild: GuildId) -> Arc<Mutex<Call>>;

	/// Call をボイスチャンネルへ参加させ、音声の接続ができるまで待つ。
	///
	/// # 引数
	/// - `call`: `call` で得た Call
	/// - `channel`: 参加するボイスチャンネル
	///
	/// # エラー
	/// 参加の失敗は `AudioError::Connect`
	///
	/// # 例
	/// `port.join(&call, channel).await?;`
	async fn join(&self, call: &Arc<Mutex<Call>>, channel: ChannelId) -> Result<(), AudioError>;

	/// サーバーの Call を消す (チャンネルに居れば退出する)。
	///
	/// # 引数
	/// - `guild`: サーバー
	///
	/// # エラー
	/// Songbird の `JoinError` (Call が無ければ `NoCall`)
	///
	/// # 例
	/// `port.remove(guild).await?;`
	async fn remove(&self, guild: GuildId) -> Result<(), JoinError>;

	/// Call が今居るボイスチャンネル (`Call::current_channel`)。
	///
	/// # 引数
	/// - `call`: 確かめる Call
	///
	/// # 戻り値
	/// チャンネルの ID。どこにも居なければ None
	///
	/// # 例
	/// `let observed = port.current_channel(&call).await;`
	async fn current_channel(&self, call: &Arc<Mutex<Call>>) -> Option<u64>;

	/// セッションの退出と移動に使う Songbird。無ければセッションは退出で `remove` せず、移動できない。
	///
	/// # 例
	/// `let manager = port.manager();`
	fn manager(&self) -> Option<Arc<Songbird>>;
}

/// `Songbird` による `CallPort`。
///
/// 呼び出し方:
/// ```ignore
/// let port = SongbirdPort::new(manager);
/// ```
pub struct SongbirdPort {
	manager: Arc<Songbird>,
}

impl SongbirdPort {
	/// 口を作る。
	///
	/// # 引数
	/// - `manager`: Gateway のイベントを受けている Songbird
	///
	/// # 例
	/// `let port = SongbirdPort::new(manager);`
	pub fn new(manager: Arc<Songbird>) -> Self {
		Self { manager }
	}
}

#[async_trait]
impl CallPort for SongbirdPort {
	/// `Songbird::get_or_insert` の Call。
	fn call(&self, guild: GuildId) -> Arc<Mutex<Call>> {
		self.manager.get_or_insert(guild)
	}

	/// `Songbird::join` と同じ手順 (Call をロックして参加を送り、ロックを放してから接続を待つ)。
	async fn join(&self, call: &Arc<Mutex<Call>>, channel: ChannelId) -> Result<(), AudioError> {
		let connecting = call.lock().await.join(channel).await;
		match connecting {
			Ok(connected) => connected
				.await
				.map_err(|error| AudioError::Connect(error.to_string())),
			Err(error) => Err(AudioError::Connect(error.to_string())),
		}
	}

	/// `Songbird::remove`。
	async fn remove(&self, guild: GuildId) -> Result<(), JoinError> {
		self.manager.remove(guild).await
	}

	/// Call をロックしてチャンネルを読む。
	async fn current_channel(&self, call: &Arc<Mutex<Call>>) -> Option<u64> {
		call.lock()
			.await
			.current_channel()
			.map(|channel| channel.get())
	}

	/// 持っている Songbird。
	fn manager(&self) -> Option<Arc<Songbird>> {
		Some(Arc::clone(&self.manager))
	}
}
