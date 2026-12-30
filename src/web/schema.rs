//! 管理画面に出す設定の項目の表。
//! - `config.example.toml` のすべての項目を持つ (試験で確かめる)
//! - 範囲は入力の目安。保存の前の検査は起動時と同じ `Config::validate` が行う
//! - `editable` が偽の項目は表示だけにする。ほかのプログラムへ渡る文字列、通信先、ファイルの場所、
//!   管理画面そのものを画面から変えられると、画面を乗っ取られたときに本体の PC まで操られるため

use crate::config::{
	MAX_CHANNEL_CAPACITY, MAX_DURATION_SECS, MAX_IMAGE_RECHECK_SECS, MAX_INTERACTIVE_QUEUE_LIMIT,
	MAX_LEAVE_CONFIRM_TIMEOUT_MS, MAX_NICONICO_HEADER_BYTES, MAX_NICONICO_INDEX_CONCURRENCY,
	MAX_NICONICO_MAX_SEGMENTS, MAX_READ_CONNECTIONS, MAX_REDIRECTS_LIMIT, MAX_RESTORE_STAGGER_MS,
	MAX_SHUTDOWN_TIMEOUT_SECS, MAX_SOUNDCLOUD_HEADER_BYTES, MAX_SOUNDCLOUD_INDEX_CONCURRENCY,
	MAX_SOUNDCLOUD_MAX_SEGMENTS, MAX_WORKER_COUNT, MIN_NICONICO_HEADER_BYTES,
	MIN_SOUNDCLOUD_HEADER_BYTES,
};

/// 項目の値の種類。
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Kind {
	/// 整数
	Int { min: u64, max: u64 },
	/// 小数
	Float { min: f64, max: f64 },
	/// はい・いいえ
	Bool,
	/// 文字列
	Text,
	/// 決まった値 (値と表示の名前)
	Choice(&'static [(&'static str, &'static str)]),
	/// 文字列の並び
	List,
}

/// 設定の 1 項目。
#[derive(Debug, Clone, Copy)]
pub struct Item {
	/// `節.項目`
	pub key: &'static str,
	pub label: &'static str,
	pub help: &'static str,
	pub kind: Kind,
	/// 単位。無ければ空
	pub unit: &'static str,
	/// 画面から変えられるか
	pub editable: bool,
}

/// 設定の節。
#[derive(Debug, Clone, Copy)]
pub struct Section {
	/// config.toml の節の名前
	pub name: &'static str,
	pub label: &'static str,
	/// ふだん触らない節か (画面では畳む)
	pub advanced: bool,
}

/// 上限の決まっていない整数の、入力の目安の上限。
const LARGE: u64 = 1_000_000_000;
/// 件数の入力の目安の上限。
const MANY: u64 = 1_000_000;
/// 日数の入力の目安の上限 (100 年)。
const DAYS: u64 = 36_500;
/// プロセスの優先度の選択肢。
const PRIORITIES: Kind = Kind::Choice(&[
	("normal", "通常"),
	("above_normal", "通常以上"),
	("high", "高"),
]);

/// 節の一覧。画面に出す順。
pub const SECTIONS: &[Section] = &[
	section("bot", "Bot の基本", false),
	section("defaults", "サーバーの初期設定", false),
	section("playback", "再生", false),
	section("direct", "添付と音声ファイルの URL", false),
	section("soundcloud", "SoundCloud", false),
	section("niconico", "ニコニコ動画", false),
	section("update", "yt-dlp の自動更新", false),
	section("cache", "保存期間", false),
	section("ui", "カードの表示", false),
	section("limits", "変更できる値の上限", true),
	section("worker", "解析のワーカー", true),
	section("health", "音声の接続の監視", true),
	section("voice", "音声の接続の待ち時間", true),
	section("gateway", "Discord との接続", true),
	section("db", "データベース", true),
	section("shutdown", "終了処理", true),
	section("restore", "再生の復元", true),
	section("paths", "ファイルの場所", true),
	section("web", "この管理画面", true),
];

/// 項目の一覧。節の中では画面に出す順。
pub const ITEMS: &[Item] = &[
	text(
		"bot.prefix",
		"コマンドの接頭辞",
		"コマンドの先頭に付ける文字。",
	),
	choice(
		"bot.log_level",
		"ログの詳しさ",
		"ふだんは info。調べものをするときだけ debug にする。",
		&[
			("error", "error (エラーだけ)"),
			("warn", "warn (警告まで)"),
			("info", "info (標準)"),
			("debug", "debug (詳細)"),
			("trace", "trace (すべて)"),
		],
	),
	int(
		"bot.log_retention_days",
		"ログを残す日数",
		"0 にすると消さない。",
		0,
		DAYS,
		"日",
	),
	text(
		"bot.activity_name",
		"ステータスの名前",
		"{prefix} は接頭辞に置き換わる。",
	),
	choice(
		"bot.activity_type",
		"ステータスの種類",
		"Bot の名前の下に出る。",
		&[
			("playing", "プレイ中"),
			("listening", "再生中"),
			("watching", "視聴中"),
			("competing", "参戦中"),
		],
	),
	priority(
		"bot.priority_class",
		"Bot の CPU の優先度",
		"音声の送信を優先するため、ふだんは「高」。",
	),
	Item {
		key: "defaults.volume",
		label: "音量の初期値",
		help: "0.25 で 25%。サーバーで音量を変えていなければ、この値を使う。",
		kind: Kind::Float { min: 0.0, max: 1.0 },
		unit: "",
		editable: true,
	},
	int(
		"defaults.queue_limit",
		"キューの最大曲数の初期値",
		"上限は「変更できる値の上限」の値。",
		1,
		MANY,
		"曲",
	),
	int(
		"defaults.playlist_limit",
		"プレイリストから追加する曲数の初期値",
		"上限は「変更できる値の上限」の値。",
		1,
		MANY,
		"曲",
	),
	int(
		"defaults.alone_timeout_secs",
		"自動退出までの秒数の初期値",
		"聞き手が居なくなってから退出するまで。0 で自動退出しない。",
		0,
		MAX_DURATION_SECS,
		"秒",
	),
	choice(
		"defaults.lang",
		"表示言語の初期値",
		"サーバーごとに変えられる。",
		&[("ja", "日本語"), ("en", "English")],
	),
	int(
		"playback.linger_secs",
		"再生が終わった後に残る時間",
		"この間に次の曲を頼むと、すぐ始まる。0 ですぐ退出する。",
		0,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"playback.prefetch_tracks",
		"先に準備する曲の数",
		"多いほど曲の切り替わりが速いが、解析の回数が増える。",
		0,
		100,
		"曲",
	),
	int(
		"playback.slow_notice_secs",
		"準備が遅いと知らせるまでの時間",
		"",
		0,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"playback.position_save_interval_secs",
		"再生位置を保存する間隔",
		"再起動の後に続きから流すために保存する。",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"playback.skip_streak_limit",
		"再生を止めるまでの失敗の数",
		"取得の不調で飛ばすのがこの回数続いたら、キューを残して止める。",
		1,
		1000,
		"回",
	),
	int(
		"playback.skip_streak_reset_secs",
		"失敗を数え直すまでの再生時間",
		"曲がこの時間流れたら、上の回数を数え直す。",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"playback.chunk_size_bytes",
		"1 回に取得する大きさ",
		"",
		1,
		LARGE,
		"バイト",
	),
	int(
		"playback.initial_chunk_size_bytes",
		"曲の始めに取得する大きさ",
		"小さいほど早く鳴り始めるが、131072 以下では逆に遅くなる。",
		1,
		LARGE,
		"バイト",
	),
	int(
		"playback.chunk_fetch_timeout_secs",
		"音声の取得の待ち時間",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"playback.chunk_fetch_attempts",
		"音声の取得を試す回数",
		"",
		1,
		100,
		"回",
	),
	int(
		"playback.url_refresh_margin_secs",
		"URL を取り直す余裕",
		"期限のこの秒数前から取り直す。",
		0,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"playback.available_wait_max_secs",
		"配信の開始を待つ上限",
		"広告の分だけ URL が使えない曲で待つ。0 で待たない。",
		0,
		MAX_DURATION_SECS,
		"秒",
	),
	fixed(
		"playback.pipe_format",
		"予備の再生方式の形式",
		"yt-dlp に渡す指定。",
		Kind::Text,
	),
	boolean(
		"direct.enabled",
		"再生を許す",
		"切ると、添付ファイルと音声ファイルの URL を断る。",
	),
	int(
		"direct.max_redirects",
		"追う転送の回数",
		"",
		0,
		MAX_REDIRECTS_LIMIT as u64,
		"回",
	),
	int(
		"direct.probe_timeout_secs",
		"URL の確認の待ち時間",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"direct.discord_fetch_timeout_secs",
		"添付の取り直しの待ち時間",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	boolean(
		"soundcloud.enabled",
		"再生を許す",
		"切ると、SoundCloud の再生を断る。",
	),
	int(
		"soundcloud.header_bytes",
		"断片の最初の取得の大きさ",
		"",
		MIN_SOUNDCLOUD_HEADER_BYTES as u64,
		MAX_SOUNDCLOUD_HEADER_BYTES as u64,
		"バイト",
	),
	int(
		"soundcloud.index_concurrency",
		"長さを調べる通信の同時の数",
		"",
		1,
		MAX_SOUNDCLOUD_INDEX_CONCURRENCY as u64,
		"本",
	),
	int(
		"soundcloud.index_timeout_secs",
		"長さを調べる処理の上限",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"soundcloud.max_segments",
		"1 曲の断片の数の上限",
		"超える長い曲は断る。",
		1,
		MAX_SOUNDCLOUD_MAX_SEGMENTS as u64,
		"個",
	),
	int(
		"soundcloud.short_link_timeout_secs",
		"短縮 URL の確認の待ち時間",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	fixed(
		"soundcloud.segment_hosts",
		"取得を許すホスト",
		"",
		Kind::List,
	),
	boolean(
		"niconico.enabled",
		"再生を許す",
		"切ると、ニコニコ動画の再生を断る。",
	),
	int(
		"niconico.header_bytes",
		"断片の最初の取得の大きさ",
		"",
		MIN_NICONICO_HEADER_BYTES as u64,
		MAX_NICONICO_HEADER_BYTES as u64,
		"バイト",
	),
	int(
		"niconico.index_concurrency",
		"長さを調べる通信の同時の数",
		"",
		1,
		MAX_NICONICO_INDEX_CONCURRENCY as u64,
		"本",
	),
	int(
		"niconico.index_timeout_secs",
		"長さを調べる処理の上限",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"niconico.max_segments",
		"1 曲の断片の数の上限",
		"超える長い曲は断る。",
		1,
		MAX_NICONICO_MAX_SEGMENTS as u64,
		"個",
	),
	fixed("niconico.segment_hosts", "取得を許すホスト", "", Kind::List),
	text(
		"update.time",
		"更新の時刻",
		"HH:MM の形。空欄で更新しない。",
	),
	boolean(
		"update.recycle_workers_daily",
		"ワーカーを毎日起動し直す",
		"更新が無い日も、同じ時刻に起動し直す。",
	),
	int(
		"update.install_timeout_secs",
		"導入の待ち時間",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"update.check_timeout_secs",
		"検査の待ち時間",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	fixed("update.packages", "導入するパッケージ", "", Kind::Text),
	fixed("update.python", "Python の版", "", Kind::Text),
	fixed("update.check_video", "検査に使う動画の ID", "", Kind::Text),
	int(
		"cache.playlist_ttl_secs",
		"プレイリストの曲順",
		"この時間は、同じプレイリストを読み直さない。",
		0,
		LARGE,
		"秒",
	),
	int("cache.search_days", "曲名の検索の結果", "", 0, DAYS, "日"),
	int(
		"cache.track_days",
		"曲の情報",
		"検索の結果の日数以上にする。",
		1,
		DAYS,
		"日",
	),
	int("cache.history_days", "再生履歴", "", 0, DAYS, "日"),
	int(
		"ui.pagination_timeout_secs",
		"ページ送りのボタンが使える時間",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"ui.image_recheck_secs",
		"カードの画像を確かめるまでの時間",
		"Discord が画像を取れていなければ 1 回だけ取り直させる。0 で確かめない。",
		0,
		MAX_IMAGE_RECHECK_SECS,
		"秒",
	),
	fixed("ui.thumbnail_url", "サムネイルの URL", "", Kind::Text),
	fixed("ui.watch_url", "動画の URL", "", Kind::Text),
	fixed(
		"ui.user_avatar_url",
		"ユーザーのアイコンの URL",
		"",
		Kind::Text,
	),
	fixed(
		"ui.member_avatar_url",
		"サーバーのアイコンの URL",
		"",
		Kind::Text,
	),
	fixed(
		"ui.default_avatar_url",
		"既定のアイコンの URL",
		"",
		Kind::Text,
	),
	fixed("ui.message_url", "メッセージの URL", "", Kind::Text),
	int(
		"limits.queue_limit_max",
		"キューの最大曲数の上限",
		"",
		1,
		MANY,
		"曲",
	),
	int(
		"limits.playlist_limit_max",
		"プレイリストから追加する曲数の上限",
		"",
		1,
		MANY,
		"曲",
	),
	int(
		"limits.alone_timeout_max_secs",
		"自動退出までの秒数の上限",
		"",
		0,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"limits.actor_mailbox",
		"サーバーごとの処理待ちの数",
		"",
		1,
		MAX_CHANNEL_CAPACITY as u64,
		"件",
	),
	int(
		"limits.actor_idle_timeout_secs",
		"使わないサーバーの処理を終えるまで",
		"音声の接続を待つ時間の合計より長くする。",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"worker.worker_count",
		"ワーカーの数",
		"1 台ごとに数十 MB のメモリを使う。",
		1,
		MAX_WORKER_COUNT as u64,
		"台",
	),
	int(
		"worker.prefetch_reserved_workers",
		"先読みに使わせない台数",
		"ワーカーの数より小さくする。",
		0,
		MAX_WORKER_COUNT as u64,
		"台",
	),
	int(
		"worker.resolve_timeout_secs",
		"解析の待ち時間",
		"",
		3,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"worker.startup_timeout_secs",
		"起動の待ち時間",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"worker.ping_interval_secs",
		"応答を確かめる間隔",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"worker.ping_timeout_secs",
		"応答の待ち時間",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"worker.interactive_queue_limit",
		"解析待ちの上限",
		"超えると「混み合っています」と断る。",
		1,
		MAX_INTERACTIVE_QUEUE_LIMIT as u64,
		"件",
	),
	int(
		"worker.queue_wait_timeout_secs",
		"解析待ちを含む待ち時間の上限",
		"解析の待ち時間以上にする。",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int("worker.max_retries", "解析をやり直す回数", "", 0, 100, "回"),
	int(
		"worker.rate_limit_backoff_secs",
		"利用制限のときの最初の待ち時間",
		"やり直すたびに倍にする。",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"worker.rate_limit_backoff_max_secs",
		"利用制限のときの待ち時間の上限",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	choice(
		COOKIES_BROWSER,
		"Cookie を使うブラウザ",
		"YouTube にログインしたブラウザ。",
		&[("", "使わない"), ("firefox", "Firefox")],
	),
	choice(
		"worker.youtube_premium",
		"YouTube Premium",
		"auto は判定のために要求が 1 回増える。",
		&[
			("auto", "自動で判定"),
			("yes", "加入している"),
			("no", "加入していない"),
		],
	),
	priority("worker.priority_class", "ワーカーの CPU の優先度", ""),
	fixed("worker.user_agent", "User-Agent", "", Kind::Text),
	int(
		"health.check_interval_secs",
		"確かめる間隔",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"health.dave_grace_secs",
		"暗号化の開始を待つ時間",
		"",
		0,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"health.dave_plaintext_tolerance_frames",
		"許す未暗号化のフレームの数",
		"",
		0,
		MANY,
		"個",
	),
	int(
		"health.unhealthy_checks",
		"異常とみなすまでの回数",
		"",
		1,
		1000,
		"回",
	),
	int(
		"health.auto_rejoin_max",
		"自動で入り直す回数の上限",
		"",
		0,
		1000,
		"回",
	),
	int(
		"health.auto_rejoin_window_secs",
		"上の回数を数える時間",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"voice.call_timeout_secs",
		"音声の操作",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"voice.join_timeout_secs",
		"参加",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"voice.access_check_timeout_secs",
		"参加の前の権限の確認",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"voice.leave_confirm_timeout_ms",
		"退出の確認",
		"",
		0,
		MAX_LEAVE_CONFIRM_TIMEOUT_MS,
		"ミリ秒",
	),
	int(
		"gateway.ready_wait_secs",
		"起動時にサーバーの情報を待つ時間",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"gateway.event_send_timeout_secs",
		"人の出入りを伝える待ち時間",
		"",
		1,
		MAX_DURATION_SECS,
		"秒",
	),
	int(
		"gateway.mention_reply_interval_secs",
		"メンションへの案内の間隔",
		"同じチャンネルで、この時間は繰り返さない。0 で毎回返す。",
		0,
		MAX_DURATION_SECS,
		"秒",
	),
	int("db.batch_size", "まとめて書く件数", "", 1, MANY, "件"),
	int(
		"db.read_connections",
		"読み取りの接続の数",
		"",
		1,
		MAX_READ_CONNECTIONS as u64,
		"本",
	),
	int(
		"db.writer_queue",
		"書き込み待ちの上限",
		"",
		1,
		MAX_CHANNEL_CAPACITY as u64,
		"件",
	),
	int(
		"shutdown.timeout_secs",
		"終了処理の上限",
		"PC の定期再起動の前に止める場合は 25 秒以下にする。",
		1,
		MAX_SHUTDOWN_TIMEOUT_SECS,
		"秒",
	),
	int(
		"restore.stagger_ms",
		"サーバーごとにずらす時間",
		"",
		0,
		MAX_RESTORE_STAGGER_MS,
		"ミリ秒",
	),
	fixed("paths.database", "データベース", "", Kind::Text),
	fixed("paths.logs", "ログ", "", Kind::Text),
	fixed("paths.ytdlp_cache", "yt-dlp のキャッシュ", "", Kind::Text),
	fixed("paths.worker_envs", "ワーカーの環境", "", Kind::Text),
	fixed("paths.worker_python", "ワーカーの Python", "", Kind::Text),
	fixed(
		"paths.worker_script",
		"ワーカーのスクリプト",
		"",
		Kind::Text,
	),
	fixed("paths.uv", "uv", "", Kind::Text),
	fixed(
		"paths.pipe_work",
		"予備の再生方式の作業場所",
		"",
		Kind::Text,
	),
	fixed("web.enabled", "画面を開く", "", Kind::Bool),
	fixed("web.listen", "待ち受けのアドレス", "", Kind::Text),
	fixed("web.allow", "接続を許す範囲", "", Kind::List),
	fixed("web.hostname", "ホスト名", "", Kind::Text),
];

/// 選択肢の外の値なら表示だけにする項目 (ブラウザの名前は yt-dlp への引数になるため)。
pub const COOKIES_BROWSER: &str = "worker.cookies_browser";

/// 項目を探す。
///
/// # 引数
/// - `key`: `節.項目`
///
/// # 例
/// `let item = find("bot.prefix")?;`
pub fn find(key: &str) -> Option<&'static Item> {
	ITEMS.iter().find(|item| item.key == key)
}

/// 節を作る。
const fn section(name: &'static str, label: &'static str, advanced: bool) -> Section {
	Section {
		name,
		label,
		advanced,
	}
}

/// 変えられる項目を作る。
const fn item(key: &'static str, label: &'static str, help: &'static str, kind: Kind) -> Item {
	Item {
		key,
		label,
		help,
		kind,
		unit: "",
		editable: true,
	}
}

/// 整数の項目を作る。
const fn int(
	key: &'static str,
	label: &'static str,
	help: &'static str,
	min: u64,
	max: u64,
	unit: &'static str,
) -> Item {
	Item {
		unit,
		..item(key, label, help, Kind::Int { min, max })
	}
}

/// 文字列の項目を作る。
const fn text(key: &'static str, label: &'static str, help: &'static str) -> Item {
	item(key, label, help, Kind::Text)
}

/// はい・いいえの項目を作る。
const fn boolean(key: &'static str, label: &'static str, help: &'static str) -> Item {
	item(key, label, help, Kind::Bool)
}

/// 選ぶ項目を作る。
const fn choice(
	key: &'static str,
	label: &'static str,
	help: &'static str,
	options: &'static [(&'static str, &'static str)],
) -> Item {
	item(key, label, help, Kind::Choice(options))
}

/// プロセスの優先度の項目を作る。
const fn priority(key: &'static str, label: &'static str, help: &'static str) -> Item {
	item(key, label, help, PRIORITIES)
}

/// 表示だけの項目を作る。
const fn fixed(key: &'static str, label: &'static str, help: &'static str, kind: Kind) -> Item {
	Item {
		editable: false,
		..item(key, label, help, kind)
	}
}

#[cfg(test)]
mod tests {
	use std::collections::BTreeSet;

	use super::*;

	const EXAMPLE: &str = include_str!("../../config.example.toml");

	#[test]
	fn schema_covers_every_example_key() {
		let example: toml::Table = toml::from_str(EXAMPLE).unwrap();
		let expected: BTreeSet<String> = example
			.iter()
			.flat_map(|(section, values)| {
				let values = values.as_table().unwrap();
				values.keys().map(move |key| format!("{section}.{key}"))
			})
			.collect();
		let listed: BTreeSet<String> = ITEMS.iter().map(|item| item.key.to_owned()).collect();
		assert_eq!(listed, expected);
		assert_eq!(listed.len(), ITEMS.len(), "重なった項目");
		let sections: BTreeSet<&str> = SECTIONS.iter().map(|section| section.name).collect();
		assert_eq!(sections, example.keys().map(String::as_str).collect());
	}

	#[test]
	fn dangerous_items_are_read_only() {
		let locked: Vec<&str> = ITEMS
			.iter()
			.filter(|item| !item.editable)
			.map(|item| item.key)
			.collect();
		for item in ITEMS {
			let must_lock = item.key.starts_with("paths.")
				|| item.key.starts_with("web.")
				|| item.key.ends_with("_url")
				|| item.key.ends_with(".segment_hosts")
				|| [
					"update.packages",
					"update.python",
					"update.check_video",
					"worker.user_agent",
					"playback.pipe_format",
				]
				.contains(&item.key);
			assert_eq!(locked.contains(&item.key), must_lock, "{}", item.key);
		}
	}
}
