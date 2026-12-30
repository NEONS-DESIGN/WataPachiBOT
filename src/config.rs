//! 設定ファイル（config.toml）の読み込みと検証。
//! - 節と項目の名前は config.example.toml と同じ
//! - 未知のキーは `deny_unknown_fields` で拒否する（綴り間違いを黙って無視しない）
//! - 既定値は config.example.toml が持つ。コードに既定値を重ねて持たない

use std::net::{Ipv4Addr, SocketAddrV4};
use std::ops::RangeInclusive;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;

use crate::audio::limits::{VoiceLimits, OUTER_MARGIN};
use crate::lang::Lang;
use crate::web::net::{is_local_address, Ipv4Range};

pub use crate::error::ConfigError;

/// URL の雛形で動画 ID に置き換える部分。
const UI_ID_PLACEHOLDER: &str = "{id}";
/// `shutdown.timeout_secs` の上限 (秒)。巨大な値で終了の期限 (`Instant + Duration`) があふれないようにする
pub const MAX_SHUTDOWN_TIMEOUT_SECS: u64 = 600;
/// 時間の設定 (秒) の上限 (7 日)。巨大な値で `Instant + Duration` や `Duration` の掛け算があふれて panic しないようにする。
/// `shutdown.timeout_secs` は別の上限、キャッシュの保持期間 (`cache.*`) は対象外
pub const MAX_DURATION_SECS: u64 = 7 * 24 * 60 * 60;
/// `restore.stagger_ms` の上限 (ミリ秒)。復元を終えるまでコマンドの受付を始めないため、
/// 誤った大きな値で起動後に長くコマンドを受け付けない状態にならないようにする
pub const MAX_RESTORE_STAGGER_MS: u64 = 5_000;
/// `worker.worker_count` の上限。1 台は数十 MB の Python のため、誤設定で数を作りすぎないようにする
pub const MAX_WORKER_COUNT: u32 = 16;
/// `db.read_connections` の上限。誤設定で接続を開きすぎてハンドルを使い切らないようにする
pub const MAX_READ_CONNECTIONS: usize = 64;
/// 待ち行列の容量 (`db.writer_queue`、`limits.actor_mailbox`) の上限。
/// tokio のチャネルとセマフォは巨大な容量で panic するため、それより十分に小さく取る
pub const MAX_CHANNEL_CAPACITY: usize = 1_000_000;
/// `playback.initial_chunk_size_bytes` を省略したときの値 (256KiB)。
/// 開発機の計測で、Songbird の入力の解析が先頭から数 KB しか読まず、64KiB では読み戻しで取り直しが起きたため、この大きさにする。
pub const DEFAULT_INITIAL_CHUNK_SIZE_BYTES: u64 = 256 * 1024;

/// `playback.initial_chunk_size_bytes` の省略時の値を返す (serde の既定値)。
fn default_initial_chunk_size() -> u64 {
	DEFAULT_INITIAL_CHUNK_SIZE_BYTES
}

/// `playback.skip_streak_reset_secs` の省略時の値 (秒)。
/// 取得の不調の間も曲は始まってすぐ失敗するため、それより十分に長く、ふつうの曲より短い長さにする
pub const DEFAULT_SKIP_STREAK_RESET_SECS: u64 = 30;

/// `playback.skip_streak_reset_secs` の省略時の値を返す (serde の既定値)。
fn default_skip_streak_reset() -> u64 {
	DEFAULT_SKIP_STREAK_RESET_SECS
}

/// `playback.linger_secs` の省略時の値 (秒)。
/// 続けて `?p` されたときに、Discord への接続 (本番で 0.5〜1 秒) を省けるようにする
pub const DEFAULT_LINGER_SECS: u64 = 30;

/// `playback.linger_secs` の省略時の値を返す (serde の既定値)。
fn default_linger() -> u64 {
	DEFAULT_LINGER_SECS
}

/// `voice.access_check_timeout_secs` の省略時の値 (秒)。
pub const DEFAULT_ACCESS_CHECK_TIMEOUT_SECS: u64 = 3;

/// `voice.access_check_timeout_secs` の省略時の値を返す (serde の既定値)。
fn default_access_check_timeout() -> u64 {
	DEFAULT_ACCESS_CHECK_TIMEOUT_SECS
}

/// `voice.leave_confirm_timeout_ms` の省略時の値 (ミリ秒)。開発機での退出の知らせは約 0.2 秒で届いた。
pub const DEFAULT_LEAVE_CONFIRM_TIMEOUT_MS: u64 = 2000;

/// `voice.leave_confirm_timeout_ms` の上限 (ミリ秒)。誤った大きな値で、入り直しが長く止まらないようにする。
pub const MAX_LEAVE_CONFIRM_TIMEOUT_MS: u64 = 10_000;

/// `voice.leave_confirm_timeout_ms` の省略時の値を返す (serde の既定値)。
fn default_leave_confirm_timeout() -> u64 {
	DEFAULT_LEAVE_CONFIRM_TIMEOUT_MS
}

/// `worker.ping_timeout_secs` の省略時の値 (秒)。
/// ping は数 ms で返り、応答の後の温め直し (1.5 秒以内) を待っても十分に収まる長さにする
pub const DEFAULT_PING_TIMEOUT_SECS: u64 = 10;

/// `worker.ping_timeout_secs` の省略時の値を返す (serde の既定値)。
fn default_ping_timeout() -> u64 {
	DEFAULT_PING_TIMEOUT_SECS
}

/// `worker.interactive_queue_limit` の省略時の値。利用者が待つ解決の待ち行列の長さの上限
/// (10 サーバーの `?p` が同時に重なっても余る長さ)。
pub const DEFAULT_INTERACTIVE_QUEUE_LIMIT: u32 = 32;
/// `worker.interactive_queue_limit` の上限 (誤設定で待ち行列が際限なく伸びないように)。
pub const MAX_INTERACTIVE_QUEUE_LIMIT: u32 = 1000;
/// `worker.queue_wait_timeout_secs` の省略時の値 (秒)。解決 1 回の上限 (30 秒) の 3 回分
pub const DEFAULT_QUEUE_WAIT_TIMEOUT_SECS: u64 = 90;

/// serde の既定値。`DEFAULT_INTERACTIVE_QUEUE_LIMIT` を返す。
fn default_interactive_queue_limit() -> u32 {
	DEFAULT_INTERACTIVE_QUEUE_LIMIT
}

/// serde の既定値。`DEFAULT_QUEUE_WAIT_TIMEOUT_SECS` を返す。
fn default_queue_wait_timeout() -> u64 {
	DEFAULT_QUEUE_WAIT_TIMEOUT_SECS
}

/// `ui.user_avatar_url` の既定値 (Discord の CDN)。
pub const DEFAULT_USER_AVATAR_URL: &str = "https://cdn.discordapp.com/avatars/{user}/{hash}.png";
/// `ui.member_avatar_url` の既定値 (Discord の CDN)。
pub const DEFAULT_MEMBER_AVATAR_URL: &str =
	"https://cdn.discordapp.com/guilds/{guild}/users/{user}/avatars/{hash}.png";
/// `ui.default_avatar_url` の既定値 (Discord の CDN)。
pub const DEFAULT_DEFAULT_AVATAR_URL: &str = "https://cdn.discordapp.com/embed/avatars/{index}.png";

/// serde の既定値。`DEFAULT_USER_AVATAR_URL` を返す。
fn default_user_avatar_url() -> String {
	DEFAULT_USER_AVATAR_URL.to_owned()
}

/// serde の既定値。`DEFAULT_MEMBER_AVATAR_URL` を返す。
fn default_member_avatar_url() -> String {
	DEFAULT_MEMBER_AVATAR_URL.to_owned()
}

/// serde の既定値。`DEFAULT_DEFAULT_AVATAR_URL` を返す。
fn default_default_avatar_url() -> String {
	DEFAULT_DEFAULT_AVATAR_URL.to_owned()
}

/// `bot.activity_name` の既定値。`{prefix}` は接頭辞に置き換える。
pub const DEFAULT_ACTIVITY_NAME: &str = "{prefix}help";

/// serde の既定値。`DEFAULT_ACTIVITY_NAME` を返す。
fn default_activity_name() -> String {
	DEFAULT_ACTIVITY_NAME.to_owned()
}

/// Bot のステータスの活動の種類 (`bot.activity_type`)。
/// - 設定ファイルでは小文字で書く (`playing` / `listening` / `watching` / `competing`)
/// - 配信中 (streaming) は配信の URL が要り、カスタム (custom) は名前の代わりに状態の文を使うため、選べない
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActivityKind {
	/// Playing
	Playing,
	/// Listening to
	Listening,
	/// Watching
	Watching,
	/// Competing in
	Competing,
}

/// `bot.activity_type` の既定値。
pub const DEFAULT_ACTIVITY_KIND: ActivityKind = ActivityKind::Listening;

/// serde の既定値。`DEFAULT_ACTIVITY_KIND` を返す。
fn default_activity_kind() -> ActivityKind {
	DEFAULT_ACTIVITY_KIND
}

/// プロセスの CPU の優先度クラス (`bot.priority_class`・`worker.priority_class`)。
///
/// - REALTIME と、NORMAL より下は選べない (OS の処理を妨げる、または音声の処理が後回しになるため)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessPriority {
	/// 通常
	Normal,
	/// 通常より上
	AboveNormal,
	/// 高
	High,
}

/// `bot.priority_class` を省略したときの値。音声の混合と送信を他の処理より先にする (旧 Bot と同じ)。
pub const DEFAULT_BOT_PRIORITY: ProcessPriority = ProcessPriority::High;
/// `worker.priority_class` を省略したときの値。解決と PipeInput の取得を、Bot より下・通常より上にする。
pub const DEFAULT_WORKER_PRIORITY: ProcessPriority = ProcessPriority::AboveNormal;

/// serde の既定値。`DEFAULT_BOT_PRIORITY` を返す。
fn default_bot_priority() -> ProcessPriority {
	DEFAULT_BOT_PRIORITY
}

/// serde の既定値。`DEFAULT_WORKER_PRIORITY` を返す。
fn default_worker_priority() -> ProcessPriority {
	DEFAULT_WORKER_PRIORITY
}

/// `paths.pipe_work` を省略したときの値。
const DEFAULT_PIPE_WORK: &str = "data/pipe-work";

/// serde の既定値。`paths.pipe_work` を省略したときは `DEFAULT_PIPE_WORK`。
fn default_pipe_work() -> PathBuf {
	PathBuf::from(DEFAULT_PIPE_WORK)
}

/// serde の既定値。`defaults.lang` を省略したときは日本語。
fn default_lang() -> Lang {
	Lang::Ja
}

/// `ui.message_url` の既定値 (Discord のメッセージへのリンク)。
pub const DEFAULT_MESSAGE_URL: &str = "https://discord.com/channels/{guild}/{channel}/{message}";
/// `ui.message_url` のサーバー ID に置き換える部分。
pub const MESSAGE_URL_GUILD: &str = "{guild}";
/// `ui.message_url` のチャンネル ID に置き換える部分。
pub const MESSAGE_URL_CHANNEL: &str = "{channel}";
/// `ui.message_url` のメッセージ ID に置き換える部分。
pub const MESSAGE_URL_MESSAGE: &str = "{message}";
/// `ui.message_url` に必ず含める置き換えの部分。
const MESSAGE_URL_PLACEHOLDERS: [&str; 3] =
	[MESSAGE_URL_GUILD, MESSAGE_URL_CHANNEL, MESSAGE_URL_MESSAGE];

/// serde の既定値。`DEFAULT_MESSAGE_URL` を返す。
fn default_message_url() -> String {
	DEFAULT_MESSAGE_URL.to_owned()
}

/// `direct.enabled` の省略時の値。
pub const DEFAULT_DIRECT_ENABLED: bool = true;
/// `direct.max_redirects` の省略時の値。
pub const DEFAULT_MAX_REDIRECTS: u32 = 5;
/// `direct.max_redirects` の上限。誤設定でリダイレクトを延々と追わないようにする
pub const MAX_REDIRECTS_LIMIT: u32 = 20;
/// `direct.probe_timeout_secs` の省略時の値 (秒)。
pub const DEFAULT_PROBE_TIMEOUT_SECS: u64 = 10;
/// `direct.discord_fetch_timeout_secs` の省略時の値 (秒)。
pub const DEFAULT_DISCORD_FETCH_TIMEOUT_SECS: u64 = 5;

/// serde の既定値。`DEFAULT_DIRECT_ENABLED` を返す。
fn default_direct_enabled() -> bool {
	DEFAULT_DIRECT_ENABLED
}

/// serde の既定値。`DEFAULT_MAX_REDIRECTS` を返す。
fn default_max_redirects() -> u32 {
	DEFAULT_MAX_REDIRECTS
}

/// serde の既定値。`DEFAULT_PROBE_TIMEOUT_SECS` を返す。
fn default_probe_timeout() -> u64 {
	DEFAULT_PROBE_TIMEOUT_SECS
}

/// serde の既定値。`DEFAULT_DISCORD_FETCH_TIMEOUT_SECS` を返す。
fn default_discord_fetch_timeout() -> u64 {
	DEFAULT_DISCORD_FETCH_TIMEOUT_SECS
}

/// `soundcloud.enabled` の省略時の値。
pub const DEFAULT_SOUNDCLOUD_ENABLED: bool = true;
/// `soundcloud.segment_hosts` の省略時の値。一覧と断片の取得を許すホスト
pub const DEFAULT_SOUNDCLOUD_SEGMENT_HOST: &str = "playback.media-streaming.soundcloud.cloud";
/// `soundcloud.header_bytes` の省略時の値 (バイト)。
pub const DEFAULT_SOUNDCLOUD_HEADER_BYTES: u32 = 4096;
/// `soundcloud.header_bytes` の下限 (バイト)。
pub const MIN_SOUNDCLOUD_HEADER_BYTES: u32 = 1024;
/// `soundcloud.header_bytes` の上限 (バイト)。
pub const MAX_SOUNDCLOUD_HEADER_BYTES: u32 = 65536;
/// `soundcloud.index_concurrency` の省略時の値。
pub const DEFAULT_SOUNDCLOUD_INDEX_CONCURRENCY: u32 = 16;
/// `soundcloud.index_concurrency` の上限。
pub const MAX_SOUNDCLOUD_INDEX_CONCURRENCY: u32 = 64;
/// `soundcloud.index_timeout_secs` の省略時の値 (秒)。
pub const DEFAULT_SOUNDCLOUD_INDEX_TIMEOUT_SECS: u64 = 15;
/// `soundcloud.max_segments` の省略時の値。
pub const DEFAULT_SOUNDCLOUD_MAX_SEGMENTS: u32 = 2000;
/// `soundcloud.max_segments` の上限。
pub const MAX_SOUNDCLOUD_MAX_SEGMENTS: u32 = 10000;
/// `soundcloud.short_link_timeout_secs` の省略時の値 (秒)。
pub const DEFAULT_SOUNDCLOUD_SHORT_LINK_TIMEOUT_SECS: u64 = 5;

/// serde の既定値。`DEFAULT_SOUNDCLOUD_ENABLED` を返す。
fn default_soundcloud_enabled() -> bool {
	DEFAULT_SOUNDCLOUD_ENABLED
}

/// serde の既定値。`DEFAULT_SOUNDCLOUD_SEGMENT_HOST` だけの一覧を返す。
fn default_soundcloud_segment_hosts() -> Vec<String> {
	vec![DEFAULT_SOUNDCLOUD_SEGMENT_HOST.to_owned()]
}

/// serde の既定値。`DEFAULT_SOUNDCLOUD_HEADER_BYTES` を返す。
fn default_soundcloud_header_bytes() -> u32 {
	DEFAULT_SOUNDCLOUD_HEADER_BYTES
}

/// serde の既定値。`DEFAULT_SOUNDCLOUD_INDEX_CONCURRENCY` を返す。
fn default_soundcloud_index_concurrency() -> u32 {
	DEFAULT_SOUNDCLOUD_INDEX_CONCURRENCY
}

/// serde の既定値。`DEFAULT_SOUNDCLOUD_INDEX_TIMEOUT_SECS` を返す。
fn default_soundcloud_index_timeout() -> u64 {
	DEFAULT_SOUNDCLOUD_INDEX_TIMEOUT_SECS
}

/// serde の既定値。`DEFAULT_SOUNDCLOUD_MAX_SEGMENTS` を返す。
fn default_soundcloud_max_segments() -> u32 {
	DEFAULT_SOUNDCLOUD_MAX_SEGMENTS
}

/// serde の既定値。`DEFAULT_SOUNDCLOUD_SHORT_LINK_TIMEOUT_SECS` を返す。
fn default_soundcloud_short_link_timeout() -> u64 {
	DEFAULT_SOUNDCLOUD_SHORT_LINK_TIMEOUT_SECS
}

/// `niconico.enabled` の省略時の値。
pub const DEFAULT_NICONICO_ENABLED: bool = true;
/// `niconico.segment_hosts` の省略時の値。一覧・鍵・断片の取得を許すホスト
pub const DEFAULT_NICONICO_SEGMENT_HOSTS: [&str; 2] =
	["delivery.domand.nicovideo.jp", "asset.domand.nicovideo.jp"];
/// `niconico.header_bytes` の省略時の値 (バイト)。
pub const DEFAULT_NICONICO_HEADER_BYTES: u32 = 4096;
/// `niconico.header_bytes` の下限 (バイト)。
pub const MIN_NICONICO_HEADER_BYTES: u32 = 1024;
/// `niconico.header_bytes` の上限 (バイト)。
pub const MAX_NICONICO_HEADER_BYTES: u32 = 65536;
/// `niconico.index_concurrency` の省略時の値。
pub const DEFAULT_NICONICO_INDEX_CONCURRENCY: u32 = 16;
/// `niconico.index_concurrency` の上限。
pub const MAX_NICONICO_INDEX_CONCURRENCY: u32 = 64;
/// `niconico.index_timeout_secs` の省略時の値 (秒)。
pub const DEFAULT_NICONICO_INDEX_TIMEOUT_SECS: u64 = 15;
/// `niconico.max_segments` の省略時の値。
pub const DEFAULT_NICONICO_MAX_SEGMENTS: u32 = 2000;
/// `niconico.max_segments` の上限。
pub const MAX_NICONICO_MAX_SEGMENTS: u32 = 10000;

/// serde の既定値。`DEFAULT_NICONICO_ENABLED` を返す。
fn default_niconico_enabled() -> bool {
	DEFAULT_NICONICO_ENABLED
}

/// serde の既定値。`DEFAULT_NICONICO_SEGMENT_HOSTS` の一覧を返す。
fn default_niconico_segment_hosts() -> Vec<String> {
	DEFAULT_NICONICO_SEGMENT_HOSTS
		.iter()
		.map(|host| (*host).to_owned())
		.collect()
}

/// serde の既定値。`DEFAULT_NICONICO_HEADER_BYTES` を返す。
fn default_niconico_header_bytes() -> u32 {
	DEFAULT_NICONICO_HEADER_BYTES
}

/// serde の既定値。`DEFAULT_NICONICO_INDEX_CONCURRENCY` を返す。
fn default_niconico_index_concurrency() -> u32 {
	DEFAULT_NICONICO_INDEX_CONCURRENCY
}

/// serde の既定値。`DEFAULT_NICONICO_INDEX_TIMEOUT_SECS` を返す。
fn default_niconico_index_timeout() -> u64 {
	DEFAULT_NICONICO_INDEX_TIMEOUT_SECS
}

/// serde の既定値。`DEFAULT_NICONICO_MAX_SEGMENTS` を返す。
fn default_niconico_max_segments() -> u32 {
	DEFAULT_NICONICO_MAX_SEGMENTS
}

/// 設定全体。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
	pub bot: BotConfig,
	pub paths: PathsConfig,
	pub defaults: DefaultsConfig,
	pub limits: LimitsConfig,
	pub worker: WorkerConfig,
	pub update: UpdateConfig,
	pub playback: PlaybackConfig,
	pub health: HealthConfig,
	pub voice: VoiceConfig,
	pub cache: CacheConfig,
	pub db: DbConfig,
	pub shutdown: ShutdownConfig,
	pub restore: RestoreConfig,
	pub ui: UiConfig,
	pub gateway: GatewayConfig,
	/// 添付ファイルと音声ファイルの URL の再生。節ごと省略できる
	#[serde(default)]
	pub direct: DirectConfig,
	/// SoundCloud の再生。節ごと省略できる
	#[serde(default)]
	pub soundcloud: SoundCloudConfig,
	/// ニコニコ動画の再生。節ごと省略できる
	#[serde(default)]
	pub niconico: NiconicoConfig,
	/// Web の管理画面。節ごと省略できる (省略時は無効)
	#[serde(default)]
	pub web: WebConfig,
}

/// `[direct]` 添付ファイルと音声ファイルの直リンクの再生。すべての項目を省略できる。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectConfig {
	/// 添付ファイルと音声ファイルの URL の再生を受け付けるか。
	/// - false なら `?p` を `error.direct_disabled` で断り、キューや復元に残った添付と直リンクの曲も飛ばす
	/// - YouTube と Bandcamp の曲には効かない
	#[serde(default = "default_direct_enabled")]
	pub enabled: bool,
	/// 直リンクで追うリダイレクトの上限回数 (0 以上 `MAX_REDIRECTS_LIMIT` 以下)
	#[serde(default = "default_max_redirects")]
	pub max_redirects: u32,
	/// 直リンクの種類と Range の対応を確かめる通信の上限 (秒)
	#[serde(default = "default_probe_timeout")]
	pub probe_timeout_secs: u64,
	/// 添付のメッセージを Discord から取り直す通信の上限 (秒)
	#[serde(default = "default_discord_fetch_timeout")]
	pub discord_fetch_timeout_secs: u64,
}

impl Default for DirectConfig {
	/// 各項目を省略したときの値で作る。
	fn default() -> Self {
		Self {
			enabled: DEFAULT_DIRECT_ENABLED,
			max_redirects: DEFAULT_MAX_REDIRECTS,
			probe_timeout_secs: DEFAULT_PROBE_TIMEOUT_SECS,
			discord_fetch_timeout_secs: DEFAULT_DISCORD_FETCH_TIMEOUT_SECS,
		}
	}
}

/// `[soundcloud]` SoundCloud の曲とプレイリストの再生。すべての項目を省略できる。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SoundCloudConfig {
	/// SoundCloud の再生を受け付けるか。
	/// - false なら `?p` を `error.soundcloud_disabled` で断り、キューや復元に残った SoundCloud の曲も飛ばす
	/// - YouTube、Bandcamp、添付と直リンクの曲には効かない
	#[serde(default = "default_soundcloud_enabled")]
	pub enabled: bool,
	/// 一覧と断片の取得を許すホスト。https で、ホストが完全一致するものだけに要求を送る
	#[serde(default = "default_soundcloud_segment_hosts")]
	pub segment_hosts: Vec<String>,
	/// 各断片の最初の取得の大きさ (バイト。1024 以上 65536 以下)。`mdat` の見出しに届かなければ足りない分を取り直す
	#[serde(default = "default_soundcloud_header_bytes")]
	pub header_bytes: u32,
	/// 断片の長さを調べる通信の同時の数 (1 以上 64 以下)
	#[serde(default = "default_soundcloud_index_concurrency")]
	pub index_concurrency: u32,
	/// 断片の長さの索引を作る処理全体の上限 (秒)
	#[serde(default = "default_soundcloud_index_timeout")]
	pub index_timeout_secs: u64,
	/// 1 曲で扱う断片の数の上限 (1 以上 10000 以下)。超える曲は `error.soundcloud_too_long` で断る
	#[serde(default = "default_soundcloud_max_segments")]
	pub max_segments: u32,
	/// 短縮 URL (`on.soundcloud.com`) の転送先を調べる通信の上限 (秒)
	#[serde(default = "default_soundcloud_short_link_timeout")]
	pub short_link_timeout_secs: u64,
}

impl Default for SoundCloudConfig {
	/// 各項目を省略したときの値で作る。
	fn default() -> Self {
		Self {
			enabled: DEFAULT_SOUNDCLOUD_ENABLED,
			segment_hosts: default_soundcloud_segment_hosts(),
			header_bytes: DEFAULT_SOUNDCLOUD_HEADER_BYTES,
			index_concurrency: DEFAULT_SOUNDCLOUD_INDEX_CONCURRENCY,
			index_timeout_secs: DEFAULT_SOUNDCLOUD_INDEX_TIMEOUT_SECS,
			max_segments: DEFAULT_SOUNDCLOUD_MAX_SEGMENTS,
			short_link_timeout_secs: DEFAULT_SOUNDCLOUD_SHORT_LINK_TIMEOUT_SECS,
		}
	}
}

/// `[niconico]` ニコニコ動画の動画とマイリストの再生。すべての項目を省略できる。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NiconicoConfig {
	/// ニコニコ動画の再生を受け付けるか。
	/// - false なら `?p` を `error.niconico_disabled` で断り、キューや復元に残ったニコニコ動画の曲も飛ばす
	/// - YouTube、Bandcamp、SoundCloud、添付と直リンクの曲には効かない
	#[serde(default = "default_niconico_enabled")]
	pub enabled: bool,
	/// 一覧・鍵・断片の取得を許すホスト。https で、ホストが完全一致するものだけに要求を送る
	#[serde(default = "default_niconico_segment_hosts")]
	pub segment_hosts: Vec<String>,
	/// 各断片の最初の取得の大きさ (バイト。1024 以上 65536 以下)。使うときに 16 の倍数へ切り上げる
	#[serde(default = "default_niconico_header_bytes")]
	pub header_bytes: u32,
	/// 断片の長さを調べる通信の同時の数 (1 以上 64 以下)
	#[serde(default = "default_niconico_index_concurrency")]
	pub index_concurrency: u32,
	/// 断片の長さの索引を作る処理全体の上限 (秒)
	#[serde(default = "default_niconico_index_timeout")]
	pub index_timeout_secs: u64,
	/// 1 曲で扱う断片の数の上限 (1 以上 10000 以下)。超える曲は `error.soundcloud_too_long` で断る
	#[serde(default = "default_niconico_max_segments")]
	pub max_segments: u32,
}

impl Default for NiconicoConfig {
	/// 各項目を省略したときの値で作る。
	fn default() -> Self {
		Self {
			enabled: DEFAULT_NICONICO_ENABLED,
			segment_hosts: default_niconico_segment_hosts(),
			header_bytes: DEFAULT_NICONICO_HEADER_BYTES,
			index_concurrency: DEFAULT_NICONICO_INDEX_CONCURRENCY,
			index_timeout_secs: DEFAULT_NICONICO_INDEX_TIMEOUT_SECS,
			max_segments: DEFAULT_NICONICO_MAX_SEGMENTS,
		}
	}
}

/// HLS の配信元 (SoundCloud・ニコニコ動画) に共通の、目録の作成と取得の設定。
///
/// - `[soundcloud]` と `[niconico]` の同じ名前の項目を 1 つにまとめた値。配信元ごとに `From` で作る
///
/// # 呼び出し例
/// ```ignore
/// let source = HlsSourceConfig::from(&config.niconico);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HlsSourceConfig {
	/// 一覧・鍵・断片の取得を許すホスト (https で完全一致するものだけ)
	pub segment_hosts: Vec<String>,
	/// 各断片の最初の取得の大きさ (バイト)
	pub header_bytes: u32,
	/// 断片の長さを調べる通信の同時の数
	pub index_concurrency: u32,
	/// 断片の長さの索引を作る処理全体の上限 (秒)
	pub index_timeout_secs: u64,
	/// 1 曲で扱う断片の数の上限
	pub max_segments: u32,
}

impl From<&SoundCloudConfig> for HlsSourceConfig {
	/// `[soundcloud]` から作る。
	///
	/// # 例
	/// `let source = HlsSourceConfig::from(&config.soundcloud);`
	fn from(config: &SoundCloudConfig) -> Self {
		Self {
			segment_hosts: config.segment_hosts.clone(),
			header_bytes: config.header_bytes,
			index_concurrency: config.index_concurrency,
			index_timeout_secs: config.index_timeout_secs,
			max_segments: config.max_segments,
		}
	}
}

impl From<&NiconicoConfig> for HlsSourceConfig {
	/// `[niconico]` から作る。
	///
	/// # 例
	/// `let source = HlsSourceConfig::from(&config.niconico);`
	fn from(config: &NiconicoConfig) -> Self {
		Self {
			segment_hosts: config.segment_hosts.clone(),
			header_bytes: config.header_bytes,
			index_concurrency: config.index_concurrency,
			index_timeout_secs: config.index_timeout_secs,
			max_segments: config.max_segments,
		}
	}
}

/// `[bot]` コマンドの接頭辞とログ。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BotConfig {
	pub prefix: String,
	pub log_level: String,
	pub log_retention_days: u32,
	/// Bot のステータスに出す名前。`{prefix}` は接頭辞に置き換える。省略時は `DEFAULT_ACTIVITY_NAME`
	#[serde(default = "default_activity_name")]
	pub activity_name: String,
	/// Bot のステータスの活動の種類。省略時は `DEFAULT_ACTIVITY_KIND`
	#[serde(default = "default_activity_kind")]
	pub activity_type: ActivityKind,
	/// Bot のプロセスの CPU の優先度クラス。省略時は `DEFAULT_BOT_PRIORITY`
	#[serde(default = "default_bot_priority")]
	pub priority_class: ProcessPriority,
}

/// `[paths]` 実行時に使うパス。相対パスは実行ディレクトリ基準。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PathsConfig {
	pub database: PathBuf,
	pub logs: PathBuf,
	pub ytdlp_cache: PathBuf,
	pub worker_envs: PathBuf,
	/// ワーカーと PipeInput が起動する python の実行ファイル。uv の venv の python.exe を指す
	/// (Python install manager のエイリアスを通すと孫が Job から抜ける)。
	pub worker_python: PathBuf,
	/// ワーカーのスクリプト (worker.py)。
	pub worker_script: PathBuf,
	/// uv の実行ファイル。PATH から探す名前でもよい。
	pub uv: PathBuf,
	/// PipeInput の yt-dlp の作業ディレクトリの置き場。子ごとにこの下へディレクトリを作る。
	/// 起動時に中の `pipe-` で始まるディレクトリを消すため、専用のディレクトリにする。省略時は `DEFAULT_PIPE_WORK`
	#[serde(default = "default_pipe_work")]
	pub pipe_work: PathBuf,
}

/// `[defaults]` サーバーごとの設定の初期値。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DefaultsConfig {
	pub volume: f32,
	pub queue_limit: u32,
	pub playlist_limit: u32,
	pub alone_timeout_secs: u32,
	/// 文面の言語。省略時は日本語
	#[serde(default = "default_lang")]
	pub lang: Lang,
}

/// `[limits]` ユーザーが変更できる値の上限と、アクターの制限。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitsConfig {
	pub queue_limit_max: u32,
	pub playlist_limit_max: u32,
	pub alone_timeout_max_secs: u32,
	pub actor_mailbox: usize,
	pub actor_idle_timeout_secs: u64,
}

/// `[worker]` Python 常駐ワーカー。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
	pub worker_count: u32,
	pub prefetch_reserved_workers: u32,
	/// Rust 側が 1 要求の応答を待つ上限 (秒)。ワーカーへはここから余裕を引いた持ち時間を渡す。
	pub resolve_timeout_secs: u64,
	/// 起動 (再起動) したワーカーが最初の ping に答えるまでの上限 (秒)。超えたら起動の失敗として扱う。
	pub startup_timeout_secs: u64,
	pub ping_interval_secs: u64,
	/// 待機中のワーカーへの ping の応答を待つ上限 (秒)。超えたら止まったワーカーとして再起動する。
	/// `resolve_timeout_secs` より長ければ `resolve_timeout_secs` を使う。
	/// 省略時は `DEFAULT_PING_TIMEOUT_SECS` (この項目より前に作った `config.toml` を読めるようにする)
	#[serde(default = "default_ping_timeout")]
	pub ping_timeout_secs: u64,
	/// 利用者が待つ解決 (`Priority::Interactive`) の待ち行列の長さの上限。満杯なら新しい要求を混雑中で断る。
	/// 省略時は `DEFAULT_INTERACTIVE_QUEUE_LIMIT`
	#[serde(default = "default_interactive_queue_limit")]
	pub interactive_queue_limit: u32,
	/// 1 つの解決の要求が、待ち行列に並んでから返事を受け取るまでの上限 (秒)。超えたら時間切れにする。
	/// `resolve_timeout_secs` 以上。省略時は `DEFAULT_QUEUE_WAIT_TIMEOUT_SECS`
	#[serde(default = "default_queue_wait_timeout")]
	pub queue_wait_timeout_secs: u64,
	pub max_retries: u32,
	/// `rate_limited` で解決をやり直すまでの最初の待ち時間 (秒)。やり直すたびに倍にする。
	pub rate_limit_backoff_secs: u64,
	/// `rate_limited` の待ち時間の上限 (秒)。
	pub rate_limit_backoff_max_secs: u64,
	/// 空文字で Cookie を使わない。
	pub cookies_browser: String,
	/// `yes` / `no` / `auto`。
	pub youtube_premium: String,
	pub user_agent: String,
	/// ワーカーと PipeInput の yt-dlp の CPU の優先度クラス。ワーカーが起動する常駐の Deno も同じにする。
	/// 省略時は `DEFAULT_WORKER_PRIORITY`
	#[serde(default = "default_worker_priority")]
	pub priority_class: ProcessPriority,
}

/// `[update]` yt-dlp の自動更新。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateConfig {
	/// `HH:MM`。空文字で更新しない。
	pub time: String,
	pub recycle_workers_daily: bool,
	/// 新しい venv に入れるパッケージ (空白区切り。`uv pip install` に渡す)。
	pub packages: String,
	/// 新しい venv の Python の版 (`uv venv --python` に渡す)。
	pub python: String,
	/// 更新の検査で解決する動画の ID。
	pub check_video: String,
	/// uv の 1 コマンドの上限 (秒)。
	pub install_timeout_secs: u64,
	/// 新しい環境の起動と検査の上限 (秒)。
	pub check_timeout_secs: u64,
}

/// `[playback]` チャンク取得と先読み。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlaybackConfig {
	pub chunk_size_bytes: u64,
	/// 曲の始めとシークの直後に、読み手が待つ取得の大きさ (バイト)。`chunk_size_bytes` 以上なら同じ大きさ。
	/// 省略時は `DEFAULT_INITIAL_CHUNK_SIZE_BYTES` (この項目より前に作った `config.toml` を読めるようにする)
	#[serde(default = "default_initial_chunk_size")]
	pub initial_chunk_size_bytes: u64,
	pub chunk_fetch_timeout_secs: u64,
	pub chunk_fetch_attempts: u32,
	pub url_refresh_margin_secs: u64,
	/// 解決結果の `available_at` まで最初の取得を待つ時間の上限 (秒)。0 は待たない。
	pub available_wait_max_secs: u64,
	pub prefetch_tracks: u32,
	pub slow_notice_secs: u64,
	pub position_save_interval_secs: u64,
	/// 曲に固有でない理由 (取得の不調) で曲を飛ばすのがこの回数続いたら、飛ばさずに再生を止める。
	/// 曲が `skip_streak_reset_secs` 秒流れる、曲が最後まで流れる、利用者が曲を替える (`?skip`・`?pnow`) と数え直す。
	/// 再生が始まっただけでは数え直さない (取得の不調では始まった直後に失敗するため)
	pub skip_streak_limit: u32,
	/// 曲がこの秒数流れたら、`skip_streak_limit` の連続を数え直す。曲の開始 (`TrackStarted`) から数え、一時停止の間も含む。見るのは健全性の確認のたびなので、数え直しの粒度は `health.check_interval_secs`。
	/// 省略時は `DEFAULT_SKIP_STREAK_RESET_SECS` (この項目より前に作った `config.toml` を読めるようにする)
	#[serde(default = "default_skip_streak_reset")]
	pub skip_streak_reset_secs: u64,
	/// キューを流し終えた後に、退出せずボイスチャンネルに残る秒数。0 ならすぐ退出する。
	/// 残っている間の `?p` は接続を省いてすぐ解決と再生に進む。聞き手が居なくなったら待たずに退出する。
	/// 省略時は `DEFAULT_LINGER_SECS` (この項目より前に作った `config.toml` を読めるようにする)
	#[serde(default = "default_linger")]
	pub linger_secs: u64,
	/// PipeInput が yt-dlp の `-f` に渡す形式の指定。
	pub pipe_format: String,
}

/// `[health]` 音声接続の監視。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HealthConfig {
	pub check_interval_secs: u64,
	pub dave_grace_secs: u64,
	pub dave_plaintext_tolerance_frames: u64,
	pub unhealthy_checks: u32,
	pub auto_rejoin_max: u32,
	pub auto_rejoin_window_secs: u64,
}

/// `[voice]` Songbird 呼び出しのタイムアウト。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VoiceConfig {
	pub call_timeout_secs: u64,
	pub join_timeout_secs: u64,
	/// 参加の前の権限の確認で、Bot の役職を REST で取り直す上限 (秒)。
	/// 省略時は `DEFAULT_ACCESS_CHECK_TIMEOUT_SECS` (この項目より前に作った `config.toml` を読めるようにする)
	#[serde(default = "default_access_check_timeout")]
	pub access_check_timeout_secs: u64,
	/// 切断の後に入り直すとき、Discord の退出の知らせを待つ上限 (ミリ秒)。
	/// 知らせが参加の途中に届くと参加が取り消されるため、届くのを待ってから参加する。
	/// 省略時は `DEFAULT_LEAVE_CONFIRM_TIMEOUT_MS`
	#[serde(default = "default_leave_confirm_timeout")]
	pub leave_confirm_timeout_ms: u64,
}

/// `[cache]` キャッシュの保持期間。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheConfig {
	pub playlist_ttl_secs: u64,
	pub search_days: u32,
	pub track_days: u32,
	pub history_days: u32,
}

/// `[db]` SQLite。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbConfig {
	pub batch_size: usize,
	pub read_connections: usize,
	pub writer_queue: usize,
}

/// `[shutdown]` 終了処理。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShutdownConfig {
	pub timeout_secs: u64,
}

/// `[restore]` 起動時の復元。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreConfig {
	pub stagger_ms: u64,
}

/// `[ui]` Embed とページ送り。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UiConfig {
	/// 動画のサムネイルの URL の雛形。`{id}` を動画 ID に置き換える。
	pub thumbnail_url: String,
	/// 動画のページの URL の雛形。`{id}` を動画 ID に置き換える。
	pub watch_url: String,
	/// ページ送りのボタンを受け付ける期間 (秒)。発行から過ぎたボタンは動かさない。
	pub pagination_timeout_secs: u64,
	/// ユーザーのアバターの URL の雛形。`{user}` と `{hash}` を置き換える。
	/// 省略時は `DEFAULT_USER_AVATAR_URL` (この項目より前に作った `config.toml` を読めるようにする)
	#[serde(default = "default_user_avatar_url")]
	pub user_avatar_url: String,
	/// サーバーのアバターの URL の雛形。`{guild}`、`{user}`、`{hash}` を置き換える。省略時は既定値
	#[serde(default = "default_member_avatar_url")]
	pub member_avatar_url: String,
	/// 既定のアバターの URL の雛形。`{index}` を置き換える。省略時は既定値
	#[serde(default = "default_default_avatar_url")]
	pub default_avatar_url: String,
	/// 添付のメッセージへのリンクの雛形。`{guild}`、`{channel}`、`{message}` を置き換える。省略時は既定値
	#[serde(default = "default_message_url")]
	pub message_url: String,
	/// 画像の付いたカードを送ってから、Discord が画像を取れたか確かめるまでの待ち (秒)。
	/// 取れていなければ同じ内容で 1 回だけ編集し直し、取り直させる。0 なら確かめない。
	/// 省略時は `DEFAULT_IMAGE_RECHECK_SECS`
	#[serde(default = "default_image_recheck")]
	pub image_recheck_secs: u64,
}

/// `ui.image_recheck_secs` の省略時の値 (秒)。
/// - Discord は送信の応答の後に画像を取りに行き、普段は 3 秒以内に大きさが埋まる
pub const DEFAULT_IMAGE_RECHECK_SECS: u64 = 5;
/// `ui.image_recheck_secs` の上限 (秒)。
pub const MAX_IMAGE_RECHECK_SECS: u64 = 60;

/// serde の既定値。`DEFAULT_IMAGE_RECHECK_SECS` を返す。
fn default_image_recheck() -> u64 {
	DEFAULT_IMAGE_RECHECK_SECS
}

/// `[gateway]` Discord の Gateway の受信。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayConfig {
	/// `Ready` の後、全ギルドの `GuildCreate` を待つ上限 (秒)。過ぎたら揃わなくても復元とコマンドの受付を始める。
	pub ready_wait_secs: u64,
	/// ボイスの状態の変化をアクターへ届けるまで、混雑時にやり直す上限 (秒)。
	pub event_send_timeout_secs: u64,
	/// Bot へのメンションに案内を返した後、同じチャンネルへ次に返すまでの間隔 (秒)。0 なら毎回返す。
	/// 省略時は `DEFAULT_MENTION_REPLY_INTERVAL_SECS`
	#[serde(default = "default_mention_reply_interval")]
	pub mention_reply_interval_secs: u64,
}

/// `gateway.mention_reply_interval_secs` の省略時の値 (秒)。
pub const DEFAULT_MENTION_REPLY_INTERVAL_SECS: u64 = 10;

/// serde の既定値。`DEFAULT_MENTION_REPLY_INTERVAL_SECS` を返す。
fn default_mention_reply_interval() -> u64 {
	DEFAULT_MENTION_REPLY_INTERVAL_SECS
}

/// `[web]` Web の管理画面。すべての項目を省略でき、省略時は無効。
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct WebConfig {
	/// 画面を開くか
	pub enabled: bool,
	/// 待ち受けの IPv4 アドレスとポート。プライベートアドレスかループバックだけを使える
	pub listen: String,
	/// 接続を許す範囲 (CIDR か 1 つのアドレス)。プライベートアドレスかループバックだけを使える
	pub allow: Vec<String>,
	/// IP アドレスのほかに使うホスト名。空なら使わない
	pub hostname: String,
}

/// 検証済みの `[web]` の値。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebAddress {
	pub listen: SocketAddrV4,
	pub allow: Vec<Ipv4Range>,
	pub hostname: Option<String>,
}

impl WebConfig {
	/// 値を検証して、型の付いた形にする。`enabled` は見ない。
	///
	/// # 戻り値
	/// 待ち受けのアドレス、接続を許す範囲、ホスト名
	///
	/// # エラー
	/// `ConfigError::Invalid`: 値が無い、書式が違う、プライベートアドレスとループバックの外を含む
	///
	/// # 例
	/// `let address = config.web.parse()?;`
	pub fn parse(&self) -> Result<WebAddress, ConfigError> {
		let listen: Option<SocketAddrV4> = self.listen.parse().ok();
		check(
			listen.is_some_and(|listen| listen.port() != 0 && is_local_address(*listen.ip())),
			"web.listen",
			"この PC の LAN の IPv4 アドレスとポート (例: 192.168.0.10:8443)。プライベートアドレスだけを使える",
		)?;
		let allow: Option<Vec<Ipv4Range>> = self
			.allow
			.iter()
			.map(|text| Ipv4Range::parse(text).filter(Ipv4Range::is_local))
			.collect();
		check(
			allow.as_ref().is_some_and(|allow| !allow.is_empty()),
			"web.allow",
			"1 件以上の範囲 (例: 192.168.0.0/24)。プライベートアドレスの範囲だけを使える",
		)?;
		check(
			self.hostname.is_empty() || is_lowercase_hostname(&self.hostname),
			"web.hostname",
			"空、または小文字のホスト名",
		)?;
		Ok(WebAddress {
			listen: listen.unwrap_or(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)),
			allow: allow.unwrap_or_default(),
			hostname: Some(self.hostname.clone()).filter(|hostname| !hostname.is_empty()),
		})
	}
}

impl Config {
	/// 設定ファイルを読み込んで検証する。
	///
	/// # 引数
	/// - `path`: config.toml のパス
	///
	/// # 戻り値
	/// 検証済みの `Config`。
	///
	/// # エラー
	/// - 読めない: `ConfigError::Read`
	/// - 構文エラー、未知のキー、型の不一致、キーの欠落: `ConfigError::Parse`
	/// - 範囲の不正: `ConfigError::Invalid`
	///
	/// # 例
	/// ```no_run
	/// # use std::path::Path;
	/// # use watapachi_bot::config::Config;
	/// let config = Config::load(Path::new("config.toml"))?;
	/// # Ok::<(), watapachi_bot::config::ConfigError>(())
	/// ```
	pub fn load(path: &Path) -> Result<Config, ConfigError> {
		let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
			path: path.to_path_buf(),
			source,
		})?;
		let config: Config = toml::from_str(&text).map_err(|source| ConfigError::Parse {
			path: path.to_path_buf(),
			source: Box::new(source),
		})?;
		config.validate()?;
		Ok(config)
	}

	/// 値の範囲を検査する。
	///
	/// - 節の順に調べ、最初に見つかった不正を返す
	/// - 0 を許さない項目は、ループの停止やゼロ割りを避けるために拒否する
	///
	/// # エラー
	/// `ConfigError::Invalid { key, reason }`。`key` は `節.項目`。
	///
	/// # 例
	/// ```ignore
	/// config.validate()?;
	/// ```
	pub fn validate(&self) -> Result<(), ConfigError> {
		self.validate_bot()?;
		self.validate_defaults_and_limits()?;
		self.validate_worker()?;
		self.validate_update_and_paths()?;
		self.validate_playback()?;
		self.validate_health()?;
		self.validate_voice()?;
		self.validate_cache_and_db()?;
		self.validate_shutdown_and_restore()?;
		self.validate_ui()?;
		self.validate_direct()?;
		self.validate_soundcloud()?;
		self.validate_niconico()?;
		self.validate_gateway()?;
		if self.web.enabled {
			self.web.parse()?;
		}
		Ok(())
	}

	/// `validate` のうち、`[bot]` の検査。
	fn validate_bot(&self) -> Result<(), ConfigError> {
		let bot = &self.bot;
		// Discord は本文の先頭の空白を落とすため、空白で始まる接頭辞には何も一致しない
		check(
			!bot.prefix.is_empty() && !bot.prefix.starts_with(char::is_whitespace),
			"bot.prefix",
			"空と、空白で始まる値にはできません",
		)?;
		check(
			!bot.activity_name.trim().is_empty(),
			"bot.activity_name",
			"空にできません",
		)?;
		check(
			matches!(
				bot.log_level.as_str(),
				"error" | "warn" | "info" | "debug" | "trace"
			),
			"bot.log_level",
			"error / warn / info / debug / trace のいずれか",
		)
	}

	/// `validate` のうち、`[defaults]` と `[limits]` の検査。
	fn validate_defaults_and_limits(&self) -> Result<(), ConfigError> {
		let d = &self.defaults;
		let l = &self.limits;
		check(
			d.volume.is_finite() && (0.0..=1.0).contains(&d.volume),
			"defaults.volume",
			"0.0 から 1.0 の範囲",
		)?;
		check(
			d.queue_limit >= 1 && d.queue_limit <= l.queue_limit_max,
			"defaults.queue_limit",
			"1 以上 limits.queue_limit_max 以下",
		)?;
		check(
			d.playlist_limit >= 1 && d.playlist_limit <= l.playlist_limit_max,
			"defaults.playlist_limit",
			"1 以上 limits.playlist_limit_max 以下",
		)?;
		check(
			d.alone_timeout_secs <= l.alone_timeout_max_secs,
			"defaults.alone_timeout_secs",
			"limits.alone_timeout_max_secs 以下",
		)?;
		check(
			(1..=MAX_CHANNEL_CAPACITY).contains(&l.actor_mailbox),
			"limits.actor_mailbox",
			&format!("1 以上 {MAX_CHANNEL_CAPACITY} 以下"),
		)?;
		check_secs(
			l.actor_idle_timeout_secs,
			1,
			"limits.actor_idle_timeout_secs",
		)
	}

	/// `validate` のうち、`[worker]` の検査。
	fn validate_worker(&self) -> Result<(), ConfigError> {
		let w = &self.worker;
		check(
			(1..=MAX_WORKER_COUNT).contains(&w.worker_count),
			"worker.worker_count",
			&format!("1 以上 {MAX_WORKER_COUNT} 以下"),
		)?;
		check(
			w.prefetch_reserved_workers < w.worker_count,
			"worker.prefetch_reserved_workers",
			"worker.worker_count 未満（先読み専用を除いた対話用が 1 つ以上要る）",
		)?;
		let margin = crate::resolver::pool::REQUEST_BUDGET_MARGIN_SECS;
		check(
			w.resolve_timeout_secs > margin && w.resolve_timeout_secs <= MAX_DURATION_SECS,
			"worker.resolve_timeout_secs",
			&format!(
				"{} 以上 {MAX_DURATION_SECS} 以下（ワーカーの持ち時間はここから {margin} 秒を引いた値）",
				margin + 1
			),
		)?;
		check_secs(w.startup_timeout_secs, 1, "worker.startup_timeout_secs")?;
		check_secs(w.ping_interval_secs, 1, "worker.ping_interval_secs")?;
		check_secs(w.ping_timeout_secs, 1, "worker.ping_timeout_secs")?;
		check(
			(1..=MAX_INTERACTIVE_QUEUE_LIMIT).contains(&w.interactive_queue_limit),
			"worker.interactive_queue_limit",
			&format!("1 以上 {MAX_INTERACTIVE_QUEUE_LIMIT} 以下"),
		)?;
		check(
			w.queue_wait_timeout_secs >= w.resolve_timeout_secs
				&& w.queue_wait_timeout_secs <= MAX_DURATION_SECS,
			"worker.queue_wait_timeout_secs",
			&format!("worker.resolve_timeout_secs 以上 {MAX_DURATION_SECS} 以下"),
		)?;
		check_secs(
			w.rate_limit_backoff_secs,
			1,
			"worker.rate_limit_backoff_secs",
		)?;
		check(
			w.rate_limit_backoff_max_secs >= w.rate_limit_backoff_secs
				&& w.rate_limit_backoff_max_secs <= MAX_DURATION_SECS,
			"worker.rate_limit_backoff_max_secs",
			&format!("worker.rate_limit_backoff_secs 以上 {MAX_DURATION_SECS} 以下"),
		)?;
		check(
			matches!(w.youtube_premium.as_str(), "yes" | "no" | "auto"),
			"worker.youtube_premium",
			"yes / no / auto のいずれか",
		)
	}

	/// `validate` のうち、`[update]` と、更新で使う `[paths]` の検査。
	fn validate_update_and_paths(&self) -> Result<(), ConfigError> {
		check(
			self.update.time.is_empty() || is_hhmm(&self.update.time),
			"update.time",
			"空、または HH:MM 形式",
		)?;
		let u = &self.update;
		check(
			!self.paths.uv.as_os_str().is_empty(),
			"paths.uv",
			"空にできません",
		)?;
		check(
			is_dedicated_dir(&self.paths.worker_envs),
			"paths.worker_envs",
			"専用のディレクトリ（空・\".\"・\"..\"・ドライブの直下は不可。\"..\" を含めない）",
		)?;
		check(
			!u.packages.trim().is_empty(),
			"update.packages",
			"空にできません",
		)?;
		check(
			!u.python.trim().is_empty(),
			"update.python",
			"空にできません",
		)?;
		check(
			!u.check_video.trim().is_empty(),
			"update.check_video",
			"空にできません",
		)?;
		check_secs(u.install_timeout_secs, 1, "update.install_timeout_secs")?;
		check_secs(u.check_timeout_secs, 1, "update.check_timeout_secs")
	}

	/// `validate` のうち、`[playback]` の検査。
	fn validate_playback(&self) -> Result<(), ConfigError> {
		let p = &self.playback;
		check(
			p.chunk_size_bytes >= 1,
			"playback.chunk_size_bytes",
			"1 以上",
		)?;
		check(
			p.initial_chunk_size_bytes >= 1,
			"playback.initial_chunk_size_bytes",
			"1 以上",
		)?;
		check_secs(
			p.chunk_fetch_timeout_secs,
			1,
			"playback.chunk_fetch_timeout_secs",
		)?;
		check(
			p.chunk_fetch_attempts >= 1,
			"playback.chunk_fetch_attempts",
			"1 以上",
		)?;
		check_secs(
			p.url_refresh_margin_secs,
			0,
			"playback.url_refresh_margin_secs",
		)?;
		check_secs(
			p.available_wait_max_secs,
			0,
			"playback.available_wait_max_secs",
		)?;
		check_secs(p.slow_notice_secs, 0, "playback.slow_notice_secs")?;
		check_secs(
			p.position_save_interval_secs,
			1,
			"playback.position_save_interval_secs",
		)?;
		check(
			!p.pipe_format.is_empty(),
			"playback.pipe_format",
			"空にできません",
		)?;
		check(
			p.skip_streak_limit >= 1,
			"playback.skip_streak_limit",
			"1 以上",
		)?;
		check_secs(
			p.skip_streak_reset_secs,
			1,
			"playback.skip_streak_reset_secs",
		)?;
		check_secs(p.linger_secs, 0, "playback.linger_secs")
	}

	/// `validate` のうち、`[health]` の検査。
	fn validate_health(&self) -> Result<(), ConfigError> {
		let h = &self.health;
		check_secs(h.check_interval_secs, 1, "health.check_interval_secs")?;
		check_secs(h.dave_grace_secs, 0, "health.dave_grace_secs")?;
		check(h.unhealthy_checks >= 1, "health.unhealthy_checks", "1 以上")?;
		check_secs(
			h.auto_rejoin_window_secs,
			1,
			"health.auto_rejoin_window_secs",
		)
	}

	/// `validate` のうち、`[voice]` と、それに左右される limits.actor_idle_timeout_secs の検査。
	fn validate_voice(&self) -> Result<(), ConfigError> {
		let v = &self.voice;
		let l = &self.limits;
		check_secs(v.call_timeout_secs, 1, "voice.call_timeout_secs")?;
		check_secs(v.join_timeout_secs, 1, "voice.join_timeout_secs")?;
		check_secs(
			v.access_check_timeout_secs,
			1,
			"voice.access_check_timeout_secs",
		)?;
		check(
			v.leave_confirm_timeout_ms <= MAX_LEAVE_CONFIRM_TIMEOUT_MS,
			"voice.leave_confirm_timeout_ms",
			&format!("{MAX_LEAVE_CONFIRM_TIMEOUT_MS} 以下"),
		)?;
		// アクターは待機の時間を過ぎると、起動中の処理 (接続を含む) を捨てて終わる。
		// 接続のタスク (参加の前の確認と接続) の上限より短いと、`?stop` の後などに残った接続の処理が後始末の途中で止まる
		let limits = VoiceLimits::new(v);
		let connect = limits.access() + limits.connect();
		check(
			Duration::from_secs(l.actor_idle_timeout_secs) > connect,
			"limits.actor_idle_timeout_secs",
			&format!(
				"音声の接続を待つ上限 ({:.1} 秒 = voice.access_check_timeout_secs + voice.join_timeout_secs + voice.call_timeout_secs × 5 + voice.leave_confirm_timeout_ms ÷ 1000 + {} 秒 × 2) より長い値",
				connect.as_secs_f64(),
				OUTER_MARGIN.as_secs()
			),
		)
	}

	/// `validate` のうち、`[cache]` と `[db]` の検査。
	fn validate_cache_and_db(&self) -> Result<(), ConfigError> {
		// 検索と解決のキャッシュは track_meta と結合して引くため、track_meta が先に消えると
		// 検索のキャッシュが残っていても当たらず、毎回ワーカーで検索し直す
		let cache = &self.cache;
		check(
			cache.track_days >= 1 && cache.track_days >= cache.search_days,
			"cache.track_days",
			"1 以上で、cache.search_days 以上",
		)?;

		let db = &self.db;
		check(db.batch_size >= 1, "db.batch_size", "1 以上")?;
		check(
			(1..=MAX_READ_CONNECTIONS).contains(&db.read_connections),
			"db.read_connections",
			&format!("1 以上 {MAX_READ_CONNECTIONS} 以下"),
		)?;
		check(
			(1..=MAX_CHANNEL_CAPACITY).contains(&db.writer_queue),
			"db.writer_queue",
			&format!("1 以上 {MAX_CHANNEL_CAPACITY} 以下"),
		)
	}

	/// `validate` のうち、`[shutdown]` と `[restore]` の検査。
	fn validate_shutdown_and_restore(&self) -> Result<(), ConfigError> {
		check(
			(1..=MAX_SHUTDOWN_TIMEOUT_SECS).contains(&self.shutdown.timeout_secs),
			"shutdown.timeout_secs",
			&format!("1 以上 {MAX_SHUTDOWN_TIMEOUT_SECS} 以下"),
		)?;
		check(
			self.restore.stagger_ms <= MAX_RESTORE_STAGGER_MS,
			"restore.stagger_ms",
			&format!("{MAX_RESTORE_STAGGER_MS} 以下"),
		)
	}

	/// `validate` のうち、`[ui]` の検査。
	fn validate_ui(&self) -> Result<(), ConfigError> {
		let ui = &self.ui;
		check(
			ui.thumbnail_url.contains(UI_ID_PLACEHOLDER),
			"ui.thumbnail_url",
			"{id} を含む URL の雛形",
		)?;
		check(
			ui.watch_url.contains(UI_ID_PLACEHOLDER),
			"ui.watch_url",
			"{id} を含む URL の雛形",
		)?;
		check_secs(ui.pagination_timeout_secs, 1, "ui.pagination_timeout_secs")?;
		check(
			MESSAGE_URL_PLACEHOLDERS
				.iter()
				.all(|p| ui.message_url.contains(p)),
			"ui.message_url",
			"{guild}・{channel}・{message} をすべて含む URL の雛形",
		)?;
		check(
			ui.image_recheck_secs <= MAX_IMAGE_RECHECK_SECS,
			"ui.image_recheck_secs",
			&format!("0 以上 {MAX_IMAGE_RECHECK_SECS} 以下"),
		)
	}

	/// `validate` のうち、`[direct]` の検査。
	fn validate_direct(&self) -> Result<(), ConfigError> {
		let d = &self.direct;
		check_secs(d.probe_timeout_secs, 1, "direct.probe_timeout_secs")?;
		check_secs(
			d.discord_fetch_timeout_secs,
			1,
			"direct.discord_fetch_timeout_secs",
		)?;
		check(
			d.max_redirects <= MAX_REDIRECTS_LIMIT,
			"direct.max_redirects",
			&format!("0 以上 {MAX_REDIRECTS_LIMIT} 以下"),
		)
	}

	/// `validate` のうち、`[soundcloud]` の検査。
	fn validate_soundcloud(&self) -> Result<(), ConfigError> {
		let s = &self.soundcloud;
		check_secs(s.index_timeout_secs, 1, "soundcloud.index_timeout_secs")?;
		check_secs(
			s.short_link_timeout_secs,
			1,
			"soundcloud.short_link_timeout_secs",
		)?;
		check_hls_source(
			"soundcloud",
			&HlsSourceConfig::from(s),
			MIN_SOUNDCLOUD_HEADER_BYTES..=MAX_SOUNDCLOUD_HEADER_BYTES,
			MAX_SOUNDCLOUD_INDEX_CONCURRENCY,
			MAX_SOUNDCLOUD_MAX_SEGMENTS,
		)
	}

	/// `validate` のうち、`[niconico]` の検査。
	fn validate_niconico(&self) -> Result<(), ConfigError> {
		let n = &self.niconico;
		check_secs(n.index_timeout_secs, 1, "niconico.index_timeout_secs")?;
		check_hls_source(
			"niconico",
			&HlsSourceConfig::from(n),
			MIN_NICONICO_HEADER_BYTES..=MAX_NICONICO_HEADER_BYTES,
			MAX_NICONICO_INDEX_CONCURRENCY,
			MAX_NICONICO_MAX_SEGMENTS,
		)
	}

	/// `validate` のうち、`[gateway]` の検査。
	fn validate_gateway(&self) -> Result<(), ConfigError> {
		let g = &self.gateway;
		check_secs(g.ready_wait_secs, 1, "gateway.ready_wait_secs")?;
		check(
			g.mention_reply_interval_secs <= MAX_DURATION_SECS,
			"gateway.mention_reply_interval_secs",
			&format!("0 以上 {MAX_DURATION_SECS} 以下"),
		)?;
		check_secs(
			g.event_send_timeout_secs,
			1,
			"gateway.event_send_timeout_secs",
		)
	}
}

/// 時間の設定 (秒) が `min` 以上 `MAX_DURATION_SECS` 以下でなければ `ConfigError::Invalid` を返す。
///
/// # 引数
/// - `value`: 設定の値
/// - `min`: 下限 (0 を許すなら 0)
/// - `key`: `節.項目`
///
/// # エラー
/// 範囲外のとき `ConfigError::Invalid`。
///
/// # 例
/// `check_secs(g.ready_wait_secs, 1, "gateway.ready_wait_secs")?;`
fn check_secs(value: u64, min: u64, key: &str) -> Result<(), ConfigError> {
	check(
		(min..=MAX_DURATION_SECS).contains(&value),
		key,
		&format!("{min} 以上 {MAX_DURATION_SECS} 以下"),
	)
}

/// HLS の配信元 (SoundCloud・ニコニコ動画) に共通の項目を検査する。`index_timeout_secs` は呼び出し側が先に調べる。
///
/// # 引数
/// - `section`: 節の名前 (`soundcloud` など)。誤りの項目名に使う
/// - `source`: 検査する値
/// - `header_bytes`: `header_bytes` の範囲
/// - `max_concurrency`: `index_concurrency` の上限
/// - `max_segments`: `max_segments` の上限
///
/// # エラー
/// 範囲外、またはホスト名が不正なとき `ConfigError::Invalid`。
///
/// # 例
/// `check_hls_source("niconico", &HlsSourceConfig::from(n), 1024..=65536, 64, 10000)?;`
fn check_hls_source(
	section: &str,
	source: &HlsSourceConfig,
	header_bytes: RangeInclusive<u32>,
	max_concurrency: u32,
	max_segments: u32,
) -> Result<(), ConfigError> {
	check(
		header_bytes.contains(&source.header_bytes),
		&format!("{section}.header_bytes"),
		&format!("{} 以上 {} 以下", header_bytes.start(), header_bytes.end()),
	)?;
	check(
		(1..=max_concurrency).contains(&source.index_concurrency),
		&format!("{section}.index_concurrency"),
		&format!("1 以上 {max_concurrency} 以下"),
	)?;
	check(
		(1..=max_segments).contains(&source.max_segments),
		&format!("{section}.max_segments"),
		&format!("1 以上 {max_segments} 以下"),
	)?;
	check(
		!source.segment_hosts.is_empty() && source.segment_hosts.iter().all(|host| is_lowercase_hostname(host)),
		&format!("{section}.segment_hosts"),
		"1 件以上の小文字のホスト名 (英小文字・数字・`-` でできた区切りを `.` でつないだもの。空の区切り、先頭と末尾の `.`、`-` で始まるか終わる区切りを含まない)",
	)
}

/// 小文字のホスト名か判定する。
///
/// - `.` で区切った各部分が空でなく、英小文字・数字・`-` だけでできていて、`-` で始まりも終わりもしなければ true
/// - URL のホストとの照合を小文字どうしの完全一致で行うため、大文字を拒む
///
/// # 引数
/// - `host`: 設定のホスト名
///
/// # 戻り値
/// 小文字のホスト名なら true。空、`.`・`..`、先頭か末尾の `.`、`-` だけの部分、大文字、スキームやポートを含むなら false
///
/// # 例
/// `assert!(is_lowercase_hostname("playback.media-streaming.soundcloud.cloud"));`
fn is_lowercase_hostname(host: &str) -> bool {
	host.split('.').all(|label| {
		!label.is_empty()
			&& !label.starts_with('-')
			&& !label.ends_with('-')
			&& label
				.chars()
				.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
	})
}

/// 条件が偽なら `ConfigError::Invalid` を返す。
///
/// # 引数
/// - `ok`: 検査の結果
/// - `key`: `節.項目`
/// - `reason`: 満たすべき条件の説明
///
/// # エラー
/// `ok` が偽のとき `ConfigError::Invalid`。
fn check(ok: bool, key: &str, reason: &str) -> Result<(), ConfigError> {
	if ok {
		Ok(())
	} else {
		Err(ConfigError::Invalid {
			key: key.to_owned(),
			reason: reason.to_owned(),
		})
	}
}

/// 片付けで中を消してよい専用のディレクトリとして使えるパスか判定する。
///
/// - 空、`.`、`..`、ドライブやルートの直下 (`C:\`、`\`) を拒む
/// - `..` を含むパスも拒む (`worker/..` のように親を指せるため)
/// - 実在するかは見ない
///
/// # 引数
/// - `path`: 設定のパス
///
/// # 戻り値
/// 最後の要素が通常の名前で、`..` を含まなければ true。
///
/// # 例
/// `assert!(is_dedicated_dir(Path::new("worker/envs")));`
fn is_dedicated_dir(path: &Path) -> bool {
	let has_parent = path
		.components()
		.any(|component| matches!(component, Component::ParentDir));
	let ends_with_name = matches!(path.components().next_back(), Some(Component::Normal(_)));
	!has_parent && ends_with_name
}

/// `HH:MM`（00:00 から 23:59）か判定する。
///
/// # 引数
/// - `s`: 判定する文字列
///
/// # 戻り値
/// 形式と範囲が正しければ true。
fn is_hhmm(s: &str) -> bool {
	let Some((h, m)) = s.split_once(':') else {
		return false;
	};
	let two_digits = |t: &str| t.len() == 2 && t.bytes().all(|b| b.is_ascii_digit());
	two_digits(h)
		&& two_digits(m)
		&& h.parse::<u32>().is_ok_and(|h| h < 24)
		&& m.parse::<u32>().is_ok_and(|m| m < 60)
}
