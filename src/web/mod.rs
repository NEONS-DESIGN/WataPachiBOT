//! Web の管理画面。
//! - Bot のプロセスの中で、LAN の中だけに HTTPS で開く。`[web]` の `enabled` が偽なら何もしない
//! - 画面の部分の失敗 (パスワードか証明書が無い、待ち受けられないなど) では Bot を止めない
//! - 要求の流れ: `listener` (接続元、TLS、数の制限) → `guard` (宛先、ログイン、合言葉) → `api`
//! - 画面の部品 (`assets`) は実行ファイルに埋め込む
//!
//! 呼び出し方:
//! ```ignore
//! let (stop, receiver) = watch::channel(false);
//! let task = web::spawn(parts, receiver);
//! // 終了の始めに
//! stop.send_replace(true);
//! task.await?;
//! ```

pub mod api;
pub mod audit;
pub mod auth;
pub mod cert;
pub mod config_edit;
pub mod guard;
pub mod listener;
pub mod net;
pub mod probe;
pub mod schema;
pub mod setup;
pub mod snapshots;
pub mod stall;
pub mod tail;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use time::OffsetDateTime;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use twilight_cache_inmemory::DefaultInMemoryCache;

use crate::app::config_guard::ConfigGuard;
use crate::config::{Config, WebAddress};
use crate::db::DbHandles;
use crate::domain::UserId;
use crate::guild::registry::GuildRegistry;
use crate::lang::GuildLangs;
use audit::Audit;
use auth::Authenticator;
use cert::CertInfo;
use config_edit::ConfigEditor;
use guard::Hosts;
use probe::BotProbe;
use snapshots::Snapshots;

/// 鍵とパスワードを置くディレクトリの名前 (記録の置き場の下)。
pub const WEB_DIR: &str = "web";
/// パスワードのハッシュのファイル。
pub const PASSWORD_FILE: &str = "password.hash";
/// 待ち受けに失敗したときに、やり直すまでの時間 (起動の直後で IP アドレスが無いときなど)。
const BIND_RETRY: Duration = Duration::from_secs(30);

/// 画面が使う Bot の部品。
pub struct WebParts {
	pub config: Arc<Config>,
	/// 設定の保存と履歴
	pub guard: ConfigGuard,
	/// 記録の置き場 (`data`)
	pub state: PathBuf,
	pub db: DbHandles,
	pub registry: Arc<GuildRegistry>,
	pub langs: Arc<GuildLangs>,
	pub cache: Arc<DefaultInMemoryCache>,
	pub bot_id: UserId,
	pub probe: Arc<dyn BotProbe>,
	/// 再起動の合図。起動し直す者が居なければ None
	pub restart: Option<watch::Sender<bool>>,
}

/// 要求の処理が共有する部品。
pub struct WebState {
	pub(crate) hosts: Hosts,
	pub(crate) auth: Authenticator,
	pub(crate) audit: Audit,
	pub(crate) editor: ConfigEditor,
	pub(crate) config: Arc<Config>,
	pub(crate) db: DbHandles,
	pub(crate) registry: Arc<GuildRegistry>,
	pub(crate) langs: Arc<GuildLangs>,
	pub(crate) cache: Arc<DefaultInMemoryCache>,
	pub(crate) bot_id: UserId,
	pub(crate) probe: Arc<dyn BotProbe>,
	pub(crate) restart: Option<watch::Sender<bool>>,
	pub(crate) snapshots: Snapshots,
	pub(crate) cert: CertInfo,
	pub(crate) started: Instant,
}

impl WebState {
	/// 部品から作る。
	///
	/// # 引数
	/// - `parts`: Bot の部品
	/// - `address`: `[web]` の設定
	/// - `password_hash`: パスワードのハッシュ
	/// - `cert`: 証明書の宛先の控え
	///
	/// # エラー
	/// ハッシュの書式が違う、操作の記録を開けない
	///
	/// # 例
	/// `let state = WebState::new(parts, &address, hash, info)?;`
	pub fn new(
		parts: WebParts,
		address: &WebAddress,
		password_hash: String,
		cert: CertInfo,
	) -> anyhow::Result<Self> {
		let audit = Audit::open(
			&parts.config.paths.logs,
			parts.config.bot.log_retention_days,
		)
		.context("操作の記録を開けません")?;
		Ok(Self {
			hosts: Hosts::new(address),
			auth: Authenticator::new(password_hash).context("パスワードのハッシュが不正です")?,
			audit,
			editor: ConfigEditor::new(parts.guard),
			config: parts.config,
			db: parts.db,
			registry: parts.registry,
			langs: parts.langs,
			cache: parts.cache,
			bot_id: parts.bot_id,
			probe: parts.probe,
			restart: parts.restart,
			snapshots: Snapshots::default(),
			cert,
			started: Instant::now(),
		})
	}
}

/// 画面のタスクを起動する。停止の合図で終わる。
///
/// # 引数
/// - `parts`: Bot の部品
/// - `stop`: true になったら止める
///
/// # 戻り値
/// タスク。画面を始められないときは、理由をログに残してすぐ終わる
///
/// # 例
/// `let task = web::spawn(parts, stop_receiver);`
pub fn spawn(parts: WebParts, stop: watch::Receiver<bool>) -> JoinHandle<()> {
	tokio::spawn(async move {
		if let Err(error) = run(parts, stop).await {
			tracing::error!("管理画面を開けません (Bot は動き続けます): {error:#}");
		}
	})
}

/// 画面の本体。
async fn run(parts: WebParts, mut stop: watch::Receiver<bool>) -> anyhow::Result<()> {
	let address = parts.config.web.parse()?;
	let dir = parts.state.join(WEB_DIR);
	let hash = read_password_hash(&dir)?;
	let (tls, info) = cert::load(&dir, &address, OffsetDateTime::now_utc())?;
	let state = Arc::new(WebState::new(parts, &address, hash, info)?);
	let listener = loop {
		match TcpListener::bind(address.listen).await {
			Ok(listener) => break listener,
			Err(error) => {
				tracing::warn!(listen = %address.listen, %error, retry_secs = BIND_RETRY.as_secs(), "管理画面を待ち受けられません。時間をおいてやり直します");
			}
		}
		tokio::select! {
			() = listener::stopped(&mut stop) => return Ok(()),
			() = tokio::time::sleep(BIND_RETRY) => {}
		}
	};
	tracing::info!(listen = %address.listen, "管理画面を開きました");
	listener::serve(listener, tls, address.allow, api::router(state), stop).await;
	tracing::info!("管理画面を閉じました");
	Ok(())
}

/// パスワードのハッシュを読む。
fn read_password_hash(dir: &Path) -> anyhow::Result<String> {
	std::fs::read_to_string(dir.join(PASSWORD_FILE))
		.map(|text| text.trim().to_owned())
		.context("パスワードがありません。watapachi-bot web-setup を実行してください")
}
