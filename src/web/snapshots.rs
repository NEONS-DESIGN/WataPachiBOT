//! 全サーバーの再生の状態の読み取り。
//! - 動いているアクターだけに問い合わせ、`READ_LIMIT` で打ち切る
//! - 返事の無いアクターには、前の問い合わせの返事が来るまで次を送らない
//!   (音声の操作で止まっているアクターのメールボックスを、画面の更新で埋めないため)
//! - 前の読み取りの後に届いた返事は、その時点の古い状態のため使わず、問い合わせ直す
//!
//! 呼び出し方:
//! ```ignore
//! let found = snapshots.read(&registry, &guilds).await;
//! ```

use std::collections::HashMap;
use std::time::Duration;

use futures::future::join_all;
use tokio::sync::oneshot::error::TryRecvError;
use tokio::sync::{oneshot, Mutex};
use tokio::time::Instant;

use crate::domain::GuildId;
use crate::guild::message::{GuildMessage, GuildSnapshot};
use crate::guild::registry::{GuildRegistry, SendError};

/// 1 回の読み取りで返事を待つ上限。
const READ_LIMIT: Duration = Duration::from_secs(1);

/// 1 サーバーの読み取りの結果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reading {
	/// アクターが動いていない (未接続)
	Idle,
	/// 返事が無い。ほかの処理で手が離せない
	Busy,
	/// 状態
	Ready(Box<GuildSnapshot>),
}

/// 返事を待っている問い合わせ。
#[derive(Default)]
pub struct Snapshots {
	waiting: Mutex<HashMap<GuildId, oneshot::Receiver<GuildSnapshot>>>,
}

impl Snapshots {
	/// 各サーバーの状態を読む。
	///
	/// # 引数
	/// - `registry`: アクターの登録簿
	/// - `guilds`: 読むサーバー
	///
	/// # 戻り値
	/// サーバーごとの結果
	///
	/// # 例
	/// `let found = snapshots.read(&registry, &[guild]).await;`
	pub async fn read(
		&self,
		registry: &GuildRegistry,
		guilds: &[GuildId],
	) -> HashMap<GuildId, Reading> {
		let mut waiting = self.waiting.lock().await;
		let deadline = Instant::now() + READ_LIMIT;
		let asked = guilds.iter().map(|&guild| {
			let receiver = waiting
				.remove(&guild)
				.and_then(still_waiting)
				.map_or_else(|| ask(registry, guild), Ok);
			async move {
				let mut receiver = match receiver {
					Ok(receiver) => receiver,
					Err(SendError::NotRunning) => return (guild, Reading::Idle, None),
					Err(SendError::Busy) => return (guild, Reading::Busy, None),
				};
				match tokio::time::timeout_at(deadline, &mut receiver).await {
					Ok(Ok(snapshot)) => (guild, Reading::Ready(Box::new(snapshot)), None),
					// 返事をせずにアクターが終わった
					Ok(Err(_)) => (guild, Reading::Idle, None),
					Err(_) => (guild, Reading::Busy, Some(receiver)),
				}
			}
		});
		let answers = join_all(asked.collect::<Vec<_>>()).await;
		let mut found = HashMap::with_capacity(answers.len());
		for (guild, reading, left) in answers {
			if let Some(receiver) = left {
				waiting.insert(guild, receiver);
			}
			found.insert(guild, reading);
		}
		found
	}
}

/// 返事をまだ待っている問い合わせだけを返す。返事が届いていたもの、アクターが終わったものは捨てる。
fn still_waiting(
	mut receiver: oneshot::Receiver<GuildSnapshot>,
) -> Option<oneshot::Receiver<GuildSnapshot>> {
	matches!(receiver.try_recv(), Err(TryRecvError::Empty)).then_some(receiver)
}

/// 動いているアクターへ問い合わせを送る。
fn ask(
	registry: &GuildRegistry,
	guild: GuildId,
) -> Result<oneshot::Receiver<GuildSnapshot>, SendError> {
	let (reply, receiver) = oneshot::channel();
	registry
		.send_existing(guild, GuildMessage::Snapshot { reply })
		.map(|()| receiver)
}
