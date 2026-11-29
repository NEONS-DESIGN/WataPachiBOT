//! LAN や loopback などの公開されていないアドレスへ要求を送らない HTTP の Client。
//!
//! - 利用者が渡した URL (直リンク・添付) を取りに行くときに使い、Bot の動く機械の LAN の機器や
//!   機械自身のサービスへ要求が届かないようにする
//! - 名前の解決: `tokio::net::lookup_host` の結果から断るアドレスを捨て、残りだけに接続させる。
//!   接続は確かめたアドレスへ直接行うため、確かめた後に名前の解決の結果が変わっても漏れない
//! - 転送 (3xx): 行き先ごとに `check_url` を当て、`max_redirects` を超えたら止める
//! - 代理 (proxy): 環境変数やシステムの代理を使わない。代理を通すと代理の側で名前を解決するため、
//!   ここでの確かめを素通りする
//! - 注意: reqwest は IP の直書きの URL (`http://192.168.0.10/`) では名前の解決を呼ばない。
//!   呼び出し側は最初の要求の前に必ず `check_url` を呼ぶ (転送の行き先はこの Client が確かめる)
//! - 断る範囲は設定で外せない。試験だけ `AddressFilter::new` でフィルタを注入する
//!
//! 呼び出し方:
//! ```ignore
//! let filter = AddressFilter::production();
//! let client = guarded_client(filter.clone(), 5)?;
//! let url: reqwest::Url = "https://example.com/a.mp3".parse()?;
//! check_url(&url, &filter)?;
//! let response = tokio::time::timeout(limit, client.get(url).send()).await??;
//! ```

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect::Policy;
use reqwest::Url;
use url::Host;

/// 要求を送ってよい URL のスキーム。
const ALLOWED_SCHEMES: &[&str] = &["http", "https"];

/// 名前の解決に渡すポート。reqwest が URL のポート (無ければスキームの既定) に置き換える。
const RESOLVE_PORT: u16 = 0;

/// 断る IPv4 の範囲 (先頭のアドレスと接頭辞の長さ)。
///
/// - 私用・CGNAT・loopback・リンクローカル・マルチキャスト・予約のほか、
///   インターネットで経路を持たない IETF の割り当て・文書用・ベンチマーク用も断る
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
const BLOCKED_V6: &[(Ipv6Addr, u8)] = &[
	// 未指定 (::)・loopback (::1)・IPv4 互換 (廃止。`::a.b.c.d`)
	(Ipv6Addr::new(0, 0, 0, 0, 0, 0, 0, 0), 96),
	// NAT64 のローカル用
	(Ipv6Addr::new(0x64, 0xff9b, 1, 0, 0, 0, 0, 0), 48),
	// 破棄用
	(Ipv6Addr::new(0x100, 0, 0, 0, 0, 0, 0, 0), 64),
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

/// IPv6 のアドレスを断るかを返す。
///
/// - IPv4 射影 (`::ffff:a.b.c.d`) は IPv4 に戻して判定する
/// - NAT64 と 6to4 は埋め込まれた IPv4 も判定する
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
	BLOCKED_V6
		.iter()
		.any(|&(base, prefix)| v6_in(ip, base, prefix))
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
/// - 最初の要求の前に呼び出し側が必ず呼ぶ。IP の直書きの URL は名前の解決を通らないため、
///   これを呼ばないと Client の側では断れない
/// - 転送の行き先には `guarded_client` の Client が自動で当てる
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

/// 名前の解決の結果から断るアドレスを捨てる。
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
	/// 名前を解決し、断るアドレスを捨てた結果を返す。
	///
	/// # エラー
	/// 名前の解決の失敗、または `GuardError` (`Blocked`・`NoAddress`)。reqwest の誤りの `source` に入る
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

/// 公開されていないアドレスへ要求を送らない HTTP の Client を作る。
///
/// - 名前の解決で断るアドレスを捨て、転送の行き先ごとに `check_url` を当てる
/// - 環境変数やシステムの代理を使わない
/// - タイムアウトは付けない。呼び出し側が要求ごとに付ける
/// - rustls の暗号プロバイダを入れた後に呼ぶ (入れる前に呼ぶと reqwest が panic する)
/// - 最初の要求の URL は Client の側では確かめきれないため、呼び出し側が `check_url` を呼ぶ
///
/// # 引数
/// - `filter`: アドレスの判定。本番は `AddressFilter::production()`
/// - `max_redirects`: 追う転送の回数の上限
///
/// # 戻り値
/// reqwest の Client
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
) -> Result<reqwest::Client, GuardError> {
	reqwest::Client::builder()
		.dns_resolver(GuardedResolver {
			filter: filter.clone(),
		})
		.redirect(redirect_policy(filter, max_redirects))
		.no_proxy()
		.build()
		.map_err(|error| GuardError::Build(error.to_string()))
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
