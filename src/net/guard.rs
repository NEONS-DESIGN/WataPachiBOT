//! LAN や loopback などの公開されていないアドレスへ要求を送らない HTTP の Client。
//!
//! - 利用者が渡した URL (直リンク・添付) を取りに行くときに使い、Bot の動く機械の LAN の機器や
//!   機械自身のサービスへ要求が届かないようにする
//! - 入口: `GuardedClient::get` が最初の URL に必ず `check_url` を当ててから要求を作る。
//!   reqwest は IP の直書きの URL (`http://192.168.0.10/`) では名前の解決を呼ばないため、
//!   入口で確かめないと直書きの LAN のアドレスへ届いてしまう
//! - 名前の解決: `tokio::net::lookup_host` の結果から断るアドレスを捨て、残りだけに接続させる。
//!   接続は確かめたアドレスへ直接行うため、確かめた後に名前の解決の結果が変わっても漏れない
//! - 転送 (3xx): 行き先ごとに `check_url` を当て、`max_redirects` を超えたら止める
//! - 代理 (proxy): 環境変数やシステムの代理を使わない。代理を通すと代理の側で名前を解決するため、
//!   ここでの確かめを素通りする
//! - 断る範囲は設定で外せない。試験だけ `AddressFilter::new` でフィルタを注入する
//!
//! 呼び出し方:
//! ```ignore
//! let client = guarded_client(AddressFilter::production(), 5)?;
//! let url: reqwest::Url = "https://example.com/a.mp3".parse()?;
//! let response = tokio::time::timeout(limit, client.get(&url)?.send()).await??;
//! ```

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect::Policy;
use reqwest::Url;
use url::Host;

/// 要求を送ってよい URL のスキーム。
const ALLOWED_SCHEMES: &[&str] = &["http", "https"];

/// 名前の解決に渡すポート。reqwest が URL のポート (無ければスキームの既定) に置き換える。
const RESOLVE_PORT: u16 = 0;
/// 接続 (TCP と TLS) の確立の上限。つながらない相手で、要求ごとの上限を 1 回の試行で使い切らないようにする。
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// 断る IPv4 の範囲 (先頭のアドレスと接頭辞の長さ)。
///
/// - 私用・CGNAT・loopback・リンクローカル・マルチキャスト・予約のほか、
///   インターネットで経路を持たない IETF の割り当て・文書用・ベンチマーク用・
///   廃止された 6to4 の中継のエニーキャストも断る
const BLOCKED_V4: &[(Ipv4Addr, u8)] = &[
	// この網 (0.0.0.0 を含む)
	(Ipv4Addr::new(0, 0, 0, 0), 8),
	// 私用
	(Ipv4Addr::new(10, 0, 0, 0), 8),
	// CGNAT の共有アドレス
	(Ipv4Addr::new(100, 64, 0, 0), 10),
	// loopback
	(Ipv4Addr::new(127, 0, 0, 0), 8),
	// リンクローカル (クラウドのメタデータの 169.254.169.254 を含む)
	(Ipv4Addr::new(169, 254, 0, 0), 16),
	// 私用
	(Ipv4Addr::new(172, 16, 0, 0), 12),
	// IETF のプロトコルの割り当て
	(Ipv4Addr::new(192, 0, 0, 0), 24),
	// 文書用 (TEST-NET-1)
	(Ipv4Addr::new(192, 0, 2, 0), 24),
	// 6to4 の中継のエニーキャスト (廃止)
	(Ipv4Addr::new(192, 88, 99, 0), 24),
	// 私用
	(Ipv4Addr::new(192, 168, 0, 0), 16),
	// ベンチマーク用
	(Ipv4Addr::new(198, 18, 0, 0), 15),
	// 文書用 (TEST-NET-2)
	(Ipv4Addr::new(198, 51, 100, 0), 24),
	// 文書用 (TEST-NET-3)
	(Ipv4Addr::new(203, 0, 113, 0), 24),
	// マルチキャスト
	(Ipv4Addr::new(224, 0, 0, 0), 4),
	// 予約 (ブロードキャストの 255.255.255.255 を含む)
	(Ipv4Addr::new(240, 0, 0, 0), 4),
];

/// 断る IPv6 の範囲 (先頭のアドレスと接頭辞の長さ)。
///
/// - IPv4 射影 (`::ffff:0:0/96`) は表に載せず、IPv4 に戻して `BLOCKED_V4` で判定する
/// - SIIT の IPv4 翻訳 (`::ffff:0:0:0/96`) は、埋め込んだ IPv4 に関わらず範囲ごと断る。
///   翻訳の装置の中でだけ使う形で、公開の名前の解決の結果には出ないため
const BLOCKED_V6: &[(Ipv6Addr, u8)] = &[
	// 未指定 (::)・loopback (::1)・IPv4 互換 (廃止。`::a.b.c.d`)
	(Ipv6Addr::new(0, 0, 0, 0, 0, 0, 0, 0), 96),
	// SIIT の IPv4 翻訳 (`::ffff:0:a.b.c.d`)
	(Ipv6Addr::new(0, 0, 0, 0, 0xffff, 0, 0, 0), 96),
	// NAT64 のローカル用
	(Ipv6Addr::new(0x64, 0xff9b, 1, 0, 0, 0, 0, 0), 48),
	// 破棄用
	(Ipv6Addr::new(0x100, 0, 0, 0, 0, 0, 0, 0), 64),
	// IETF のプロトコルの割り当て (Teredo の 2001::/32、ORCHID の 2001:10::/28 などを含む)
	(Ipv6Addr::new(0x2001, 0, 0, 0, 0, 0, 0, 0), 23),
	// 文書用
	(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 0), 32),
	// 文書用
	(Ipv6Addr::new(0x3fff, 0, 0, 0, 0, 0, 0, 0), 20),
	// SRv6 の SID
	(Ipv6Addr::new(0x5f00, 0, 0, 0, 0, 0, 0, 0), 16),
	// ユニークローカル
	(Ipv6Addr::new(0xfc00, 0, 0, 0, 0, 0, 0, 0), 7),
	// リンクローカル
	(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 0), 10),
	// サイトローカル (廃止)
	(Ipv6Addr::new(0xfec0, 0, 0, 0, 0, 0, 0, 0), 10),
	// マルチキャスト
	(Ipv6Addr::new(0xff00, 0, 0, 0, 0, 0, 0, 0), 8),
];

/// NAT64 の既定の接頭辞 (`64:ff9b::/96`)。下位 32 ビットに IPv4 を埋め込む。
const NAT64_PREFIX: (Ipv6Addr, u8) = (Ipv6Addr::new(0x64, 0xff9b, 0, 0, 0, 0, 0, 0), 96);

/// 6to4 の接頭辞 (`2002::/16`)。続く 32 ビットに IPv4 を埋め込む。
const SIX_TO_FOUR_PREFIX: (Ipv6Addr, u8) = (Ipv6Addr::new(0x2002, 0, 0, 0, 0, 0, 0, 0), 16);

/// IPv4 のアドレスが範囲に入るかを返す。
///
/// # 引数
/// - `ip`: 調べるアドレス
/// - `base`: 範囲の先頭のアドレス
/// - `prefix`: 接頭辞の長さ (0〜32)。0 ならすべてのアドレスが入る
///
/// # 戻り値
/// 範囲に入れば true
///
/// # 例
/// `v4_in(ip, Ipv4Addr::new(10, 0, 0, 0), 8)`
fn v4_in(ip: Ipv4Addr, base: Ipv4Addr, prefix: u8) -> bool {
	// 32 - prefix が 32 (prefix が 0) のときは左シフトが溢れるため、すべてを通すマスク 0 にする
	let mask = u32::MAX
		.checked_shl(u32::from(32u8.saturating_sub(prefix)))
		.unwrap_or(0);
	(u32::from(ip) & mask) == (u32::from(base) & mask)
}

/// IPv6 のアドレスが範囲に入るかを返す。
///
/// # 引数
/// - `ip`: 調べるアドレス
/// - `base`: 範囲の先頭のアドレス
/// - `prefix`: 接頭辞の長さ (0〜128)。0 ならすべてのアドレスが入る
///
/// # 戻り値
/// 範囲に入れば true
///
/// # 例
/// `v6_in(ip, Ipv6Addr::new(0xfc00, 0, 0, 0, 0, 0, 0, 0), 7)`
fn v6_in(ip: Ipv6Addr, base: Ipv6Addr, prefix: u8) -> bool {
	// 128 - prefix が 128 (prefix が 0) のときは左シフトが溢れるため、すべてを通すマスク 0 にする
	let mask = u128::MAX
		.checked_shl(u32::from(128u8.saturating_sub(prefix)))
		.unwrap_or(0);
	(u128::from(ip) & mask) == (u128::from(base) & mask)
}

/// IPv4 のアドレスを断るかを返す。
///
/// # 引数
/// - `ip`: 調べるアドレス
///
/// # 戻り値
/// `BLOCKED_V4` のどれかに入れば true
///
/// # 例
/// `is_blocked_v4(Ipv4Addr::new(192, 168, 0, 10))` は true
fn is_blocked_v4(ip: Ipv4Addr) -> bool {
	BLOCKED_V4
		.iter()
		.any(|&(base, prefix)| v4_in(ip, base, prefix))
}

/// NAT64 や 6to4 の IPv6 に埋め込まれた IPv4 を取り出す。
///
/// - 変換の装置を通すと、埋め込んだ IPv4 のアドレスへ届くことがあるため、その IPv4 でも判定する
///
/// # 引数
/// - `ip`: 調べるアドレス
///
/// # 戻り値
/// 埋め込みの形なら IPv4、そうでなければ None
///
/// # 例
/// `embedded_ipv4("64:ff9b::a00:1".parse()?)` は `Some(10.0.0.1)`
fn embedded_ipv4(ip: Ipv6Addr) -> Option<Ipv4Addr> {
	let bits = u128::from(ip);
	let (nat64_base, nat64_prefix) = NAT64_PREFIX;
	if v6_in(ip, nat64_base, nat64_prefix) {
		// 下位 32 ビットを取り出すための切り詰め
		return Some(Ipv4Addr::from(bits as u32));
	}
	let (six_to_four_base, six_to_four_prefix) = SIX_TO_FOUR_PREFIX;
	if v6_in(ip, six_to_four_base, six_to_four_prefix) {
		// 上位 16 ビットの接頭辞に続く 32 ビットを取り出すための切り詰め
		return Some(Ipv4Addr::from((bits >> 80) as u32));
	}
	None
}

/// IPv6 のアドレスが `BLOCKED_V6` のどれかに入るかを返す。埋め込みの IPv4 は見ない。
///
/// # 引数
/// - `ip`: 調べるアドレス
///
/// # 戻り値
/// 表のどれかに入れば true
///
/// # 例
/// `in_blocked_v6_table("fc00::1".parse()?)` は true
fn in_blocked_v6_table(ip: Ipv6Addr) -> bool {
	BLOCKED_V6
		.iter()
		.any(|&(base, prefix)| v6_in(ip, base, prefix))
}

/// IPv6 のアドレスを断るかを返す。
///
/// - IPv4 射影 (`::ffff:a.b.c.d`) は IPv4 に戻して判定する
/// - NAT64 と 6to4 は埋め込まれた IPv4 も判定する
///
/// # 引数
/// - `ip`: 調べるアドレス
///
/// # 戻り値
/// 要求を送ってはいけないアドレスなら true
///
/// # 例
/// `is_blocked_v6("fe80::1".parse()?)` は true
fn is_blocked_v6(ip: Ipv6Addr) -> bool {
	if let Some(v4) = ip.to_ipv4_mapped() {
		return is_blocked_v4(v4);
	}
	if embedded_ipv4(ip).is_some_and(is_blocked_v4) {
		return true;
	}
	in_blocked_v6_table(ip)
}

/// 公開されていないアドレス (LAN・loopback・リンクローカル・マルチキャスト・予約など) かを返す。
///
/// # 引数
/// - `ip`: 調べるアドレス
///
/// # 戻り値
/// 要求を送ってはいけないアドレスなら true
///
/// # 例
/// ```ignore
/// assert!(is_blocked_ip("192.168.0.10".parse()?));
/// assert!(!is_blocked_ip("1.1.1.1".parse()?));
/// ```
pub fn is_blocked_ip(ip: IpAddr) -> bool {
	match ip {
		IpAddr::V4(v4) => is_blocked_v4(v4),
		IpAddr::V6(v6) => is_blocked_v6(v6),
	}
}

/// 要求を送ってよいアドレスの判定。名前の解決と転送の両方で使う。
///
/// - 中の関数は、断るアドレスなら true を返す
/// - 本番は `production()` (`is_blocked_ip`) だけを使う。`new` は試験でフィルタを注入するため
///
/// # 例
/// ```ignore
/// let filter = AddressFilter::production();
/// assert!(filter.is_blocked("10.0.0.1".parse()?));
/// ```
#[derive(Clone)]
pub struct AddressFilter(Arc<dyn Fn(IpAddr) -> bool + Send + Sync>);

impl AddressFilter {
	/// 本番の判定 (`is_blocked_ip`) を使うフィルタを作る。
	///
	/// # 例
	/// `let filter = AddressFilter::production();`
	pub fn production() -> Self {
		Self(Arc::new(is_blocked_ip))
	}

	/// 任意の判定を使うフィルタを作る。試験で試験のサーバー (127.0.0.1) を通すために使う。
	///
	/// # 引数
	/// - `blocked`: 断るアドレスなら true を返す関数
	///
	/// # 例
	/// `AddressFilter::new(|ip| ip != IpAddr::from([127, 0, 0, 1]) && is_blocked_ip(ip))`
	pub fn new<F>(blocked: F) -> Self
	where
		F: Fn(IpAddr) -> bool + Send + Sync + 'static,
	{
		Self(Arc::new(blocked))
	}

	/// アドレスを断るかを返す。
	///
	/// # 引数
	/// - `ip`: 調べるアドレス
	///
	/// # 戻り値
	/// 断るなら true
	///
	/// # 例
	/// `if filter.is_blocked(ip) { ... }`
	pub fn is_blocked(&self, ip: IpAddr) -> bool {
		(self.0)(ip)
	}
}

impl fmt::Debug for AddressFilter {
	/// 中の関数は表示できないため、型の名前だけを出す。
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("AddressFilter").finish_non_exhaustive()
	}
}

/// URL の確かめ・名前の解決・Client の作成の失敗。
#[derive(Debug, thiserror::Error)]
pub enum GuardError {
	/// http と https 以外のスキーム
	#[error("http か https の URL ではありません")]
	Scheme,
	/// URL に利用者名かパスワードが含まれている
	#[error("URL に利用者名かパスワードが含まれています")]
	Credentials,
	/// 公開されていないアドレス。IP の直書きか、名前の解決の結果 (すべて断ったときの最初のもの)
	#[error("公開されていないアドレスには接続しません: {0}")]
	Blocked(IpAddr),
	/// URL にホストが無い、または名前を解決してもアドレスが 1 つも無い
	#[error("接続先のアドレスが見つかりません")]
	NoAddress,
	/// Client を作れない (TLS の初期化の失敗など)
	#[error("HTTP の Client を作れません: {0}")]
	Build(String),
}

/// URL のスキーム・利用者情報・IP の直書きのホストを確かめる。
///
/// - `GuardedClient::get` と `GuardedClient::check` が最初の URL に当てる。
///   IP の直書きの URL は名前の解決を通らないため、これを当てないと断れない
/// - 転送の行き先には `guarded_client` の Client の転送の方針が当てる
/// - ホストが名前なら通す (名前の解決のときに解決の結果を確かめる)
///
/// # 引数
/// - `url`: 確かめる URL
/// - `filter`: アドレスの判定
///
/// # 戻り値
/// 要求を送ってよければ `Ok(())`
///
/// # エラー
/// - `Scheme`: http と https 以外
/// - `Credentials`: 利用者名かパスワードがある
/// - `Blocked`: ホストが断るアドレスの直書き
/// - `NoAddress`: ホストが無い
///
/// # 例
/// ```ignore
/// check_url(&"https://example.com/a.mp3".parse()?, &AddressFilter::production())?;
/// ```
pub fn check_url(url: &Url, filter: &AddressFilter) -> Result<(), GuardError> {
	if !ALLOWED_SCHEMES.contains(&url.scheme()) {
		return Err(GuardError::Scheme);
	}
	if !url.username().is_empty() || url.password().is_some() {
		return Err(GuardError::Credentials);
	}
	let ip = match url.host() {
		None => return Err(GuardError::NoAddress),
		Some(Host::Domain(_)) => return Ok(()),
		Some(Host::Ipv4(v4)) => IpAddr::V4(v4),
		Some(Host::Ipv6(v6)) => IpAddr::V6(v6),
	};
	if filter.is_blocked(ip) {
		return Err(GuardError::Blocked(ip));
	}
	Ok(())
}

/// 名前の解決の結果から断るアドレスを捨てる。並びは保つ。
///
/// # 引数
/// - `found`: 名前の解決の結果
/// - `filter`: アドレスの判定
///
/// # 戻り値
/// 断らなかったアドレス (1 つ以上)
///
/// # エラー
/// - `NoAddress`: 解決の結果が空
/// - `Blocked`: すべて断った (最初のアドレスを返す)
///
/// # 例
/// `let allowed = keep_allowed(found, &filter)?;`
fn keep_allowed(
	found: Vec<SocketAddr>,
	filter: &AddressFilter,
) -> Result<Vec<SocketAddr>, GuardError> {
	let first = found
		.first()
		.map(SocketAddr::ip)
		.ok_or(GuardError::NoAddress)?;
	let allowed: Vec<SocketAddr> = found
		.into_iter()
		.filter(|addr| !filter.is_blocked(addr.ip()))
		.collect();
	if allowed.is_empty() {
		return Err(GuardError::Blocked(first));
	}
	Ok(allowed)
}

/// 名前を解決し、断るアドレスを捨てる。`GuardedResolver` の本体。
///
/// # 引数
/// - `host`: 解決する名前
/// - `filter`: アドレスの判定
///
/// # 戻り値
/// 接続してよいアドレス
///
/// # エラー
/// 名前の解決の失敗 (`std::io::Error`)、または `keep_allowed` の `GuardError`
///
/// # 例
/// `let addrs = resolve_guarded(host, filter).await?;`
async fn resolve_guarded(
	host: String,
	filter: AddressFilter,
) -> Result<Addrs, Box<dyn std::error::Error + Send + Sync>> {
	let found: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), RESOLVE_PORT))
		.await?
		.collect();
	let allowed = keep_allowed(found, &filter)?;
	Ok(Box::new(allowed.into_iter()))
}

/// 断るアドレスを捨てる名前の解決。`guarded_client` が Client に設定する。
struct GuardedResolver {
	filter: AddressFilter,
}

impl Resolve for GuardedResolver {
	/// 名前を解決し、断るアドレスを捨てた結果を返す。reqwest が接続の前に呼ぶ。
	///
	/// # 引数
	/// - `name`: 解決する名前 (IP の直書きのホストでは reqwest は呼ばない)
	///
	/// # 戻り値
	/// 接続してよいアドレスを返す Future
	///
	/// # エラー
	/// 名前の解決の失敗、または `GuardError` (`Blocked`・`NoAddress`)。reqwest の誤りの `source` に入る
	///
	/// # 例
	/// `let addrs = GuardedResolver { filter }.resolve("example.com".parse()?).await?;`
	fn resolve(&self, name: Name) -> Resolving {
		Box::pin(resolve_guarded(
			name.as_str().to_owned(),
			self.filter.clone(),
		))
	}
}

/// 転送の行き先ごとに `check_url` を当て、`max_redirects` を超えたら止める転送の方針を作る。
///
/// # 引数
/// - `filter`: アドレスの判定
/// - `max_redirects`: 追う転送の回数の上限
///
/// # 戻り値
/// reqwest の転送の方針
///
/// # 例
/// `builder.redirect(redirect_policy(filter, 5))`
fn redirect_policy(filter: AddressFilter, max_redirects: u32) -> Policy {
	// u32 が usize に収まらない環境は無いが、収まらなければ上限なしと同じ扱いにする
	let limit = Policy::limited(usize::try_from(max_redirects).unwrap_or(usize::MAX));
	Policy::custom(move |attempt| {
		if let Err(error) = check_url(attempt.url(), &filter) {
			return attempt.error(error);
		}
		limit.redirect(attempt)
	})
}

/// 公開されていないアドレスへ要求を送らない HTTP の Client。`guarded_client` で作る。
///
/// - 要求は `get` で作る。`get` は最初の URL に `check_url` を当て、断るなら要求を作らない
/// - 転送の行き先は転送の方針が、名前は名前の解決が確かめる
/// - 複製は中の reqwest の Client を共有する (接続を使い回す)
///
/// # 例
/// ```ignore
/// let client = guarded_client(AddressFilter::production(), 5)?;
/// let response = client.get(&url)?.send().await?;
/// ```
#[derive(Clone, Debug)]
pub struct GuardedClient {
	inner: reqwest::Client,
	filter: AddressFilter,
}

impl GuardedClient {
	/// 最初の URL を確かめてから GET の要求を作る。
	///
	/// # 引数
	/// - `url`: 取りに行く URL
	///
	/// # 戻り値
	/// 送る前の要求。タイムアウトは呼び出し側が付ける
	///
	/// # エラー
	/// `check_url` の誤り (`Scheme`・`Credentials`・`Blocked`・`NoAddress`)。このときは何も送らない
	///
	/// # 例
	/// ```ignore
	/// let response = tokio::time::timeout(limit, client.get(&url)?.send()).await??;
	/// ```
	pub fn get(&self, url: &Url) -> Result<reqwest::RequestBuilder, GuardError> {
		self.check(url)?;
		Ok(self.inner.get(url.clone()))
	}

	/// この Client のフィルタで URL を確かめる。要求を作らずに確かめだけが要る呼び出し側が使う。
	///
	/// # 引数
	/// - `url`: 確かめる URL
	///
	/// # 戻り値
	/// 要求を送ってよければ `Ok(())`
	///
	/// # エラー
	/// `check_url` と同じ
	///
	/// # 例
	/// `client.check(&url)?;`
	pub fn check(&self, url: &Url) -> Result<(), GuardError> {
		check_url(url, &self.filter)
	}

	/// 中の reqwest の Client を返す。`check` か `check_url` を通った URL を取りに行く
	/// ストリームの取得の部品だけが使う。
	///
	/// - 転送の行き先は転送の方針が、名前は名前の解決が引き続き確かめる
	/// - 確かめていない URL をこの Client に渡すと、IP の直書きの LAN のアドレスへ届く
	///
	/// # 戻り値
	/// 守りの設定の付いた reqwest の Client (接続を共有する複製)
	///
	/// # 例
	/// `let http = client.prechecked_client();`
	pub(crate) fn prechecked_client(&self) -> reqwest::Client {
		self.inner.clone()
	}
}

/// 公開されていないアドレスへ要求を送らない HTTP の Client を作る。
///
/// - 名前の解決で断るアドレスを捨て、転送の行き先ごとに `check_url` を当てる
/// - 環境変数やシステムの代理を使わない
/// - 接続の確立だけに上限 (`CONNECT_TIMEOUT`) を付ける。要求の全体の上限は呼び出し側が要求ごとに付ける
/// - rustls の暗号プロバイダを入れた後に呼ぶ (入れる前に呼ぶと reqwest が panic する)
///
/// # 引数
/// - `filter`: アドレスの判定。本番は `AddressFilter::production()`
/// - `max_redirects`: 追う転送の回数の上限
///
/// # 戻り値
/// 最初の URL を必ず確かめる `GuardedClient`
///
/// # エラー
/// `Build`: Client を作れない (TLS の初期化の失敗など)
///
/// # 例
/// ```ignore
/// let client = guarded_client(AddressFilter::production(), 5)?;
/// ```
pub fn guarded_client(
	filter: AddressFilter,
	max_redirects: u32,
) -> Result<GuardedClient, GuardError> {
	let inner = reqwest::Client::builder()
		.dns_resolver(GuardedResolver {
			filter: filter.clone(),
		})
		.redirect(redirect_policy(filter.clone(), max_redirects))
		.no_proxy()
		.connect_timeout(CONNECT_TIMEOUT)
		.build()
		.map_err(|error| GuardError::Build(error.to_string()))?;
	Ok(GuardedClient { inner, filter })
}

/// reqwest の誤りの原因をたどり、名前の解決か転送で断ったアドレスを返す。
///
/// # 引数
/// - `error`: 要求の誤り
///
/// # 戻り値
/// 原因に `GuardError::Blocked` があればそのアドレス、無ければ None
///
/// # 例
/// ```ignore
/// if let Some(ip) = blocked_cause(&error) { ... }
/// ```
pub fn blocked_cause(error: &reqwest::Error) -> Option<IpAddr> {
	let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
	while let Some(cause) = current {
		if let Some(GuardError::Blocked(ip)) = cause.downcast_ref::<GuardError>() {
			return Some(*ip);
		}
		current = cause.source();
	}
	None
}

#[cfg(test)]
mod tests {
	use super::*;

	/// 文字列からソケットのアドレスを作る (ポートは 0)。
	fn addr(ip: &str) -> SocketAddr {
		SocketAddr::new(ip.parse().unwrap(), 0)
	}

	#[test]
	fn keep_allowed_drops_only_blocked_addresses_in_order() {
		let found = vec![
			addr("1.1.1.1"),
			addr("192.168.0.1"),
			addr("::1"),
			addr("2606:4700::1111"),
		];
		let allowed = keep_allowed(found, &AddressFilter::production()).unwrap();
		assert_eq!(allowed, vec![addr("1.1.1.1"), addr("2606:4700::1111")]);
	}

	#[test]
	fn keep_allowed_reports_first_address_when_all_blocked() {
		let found = vec![addr("::1"), addr("127.0.0.1")];
		let error = keep_allowed(found, &AddressFilter::production()).unwrap_err();
		let first: IpAddr = "::1".parse().unwrap();
		assert!(matches!(error, GuardError::Blocked(ip) if ip == first));
	}

	#[test]
	fn keep_allowed_reports_no_address_for_empty_answer() {
		let error = keep_allowed(Vec::new(), &AddressFilter::production()).unwrap_err();
		assert!(matches!(error, GuardError::NoAddress));
	}

	#[test]
	fn v6_table_boundaries() {
		// SIIT の IPv4 翻訳 (::ffff:0:0:0/96) の両端は入り、両隣は入らない
		for ip in ["::ffff:0:0:0", "::ffff:0:ffff:ffff"] {
			assert!(in_blocked_v6_table(ip.parse().unwrap()), "{ip}");
		}
		for ip in ["::fffe:ffff:ffff:ffff", "::ffff:1:0:0"] {
			assert!(!in_blocked_v6_table(ip.parse().unwrap()), "{ip}");
		}
		// IETF のプロトコルの割り当て (2001::/23) の両端は入り、両隣は入らない
		for ip in ["2001::", "2001:1ff:ffff:ffff:ffff:ffff:ffff:ffff"] {
			assert!(in_blocked_v6_table(ip.parse().unwrap()), "{ip}");
		}
		for ip in ["2000:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "2001:200::"] {
			assert!(!in_blocked_v6_table(ip.parse().unwrap()), "{ip}");
		}
	}
}
