//! `?p` の引数の分類。
//! - URL なら YouTube の動画かプレイリストか、SoundCloud の曲かプレイリストか、ニコニコ動画の動画かマイリストか、Bandcamp の曲かアルバムか、
//!   それ以外の直リンクかを見分ける
//! - YouTube と SoundCloud とニコニコ動画と Bandcamp の知らない形の URL、認証情報つきの URL、長すぎる URL は受け付けない
//! - 上の 4 つのサイト以外の http(s) の URL は、音声ファイルの直リンクの曲として扱う
//! - `watch?v=X&list=Y` は動画 X だけを再生する (プレイリストとして扱わない)
//! - URL でない文字列は検索語として扱う。囲みと空白を除いて何も残らなければ `Empty` (検索しない)
//! - 呼び出し: `match query::classify(text) { Query::Track(key) => ..., ... }`

use url::Url;

use crate::domain::{
	is_niconico_video_id, is_soundcloud_api_segments, is_soundcloud_name,
	is_soundcloud_private_segment, is_soundcloud_track_segments, is_video_id, is_youtube_host,
	url_path_segments, TrackKey, NICONICO_MYLIST_PREFIX, NICONICO_WATCH_PREFIX,
	SOUNDCLOUD_API_HOST, SOUNDCLOUD_HOST, SOUNDCLOUD_RESERVED, SOUNDCLOUD_SECRET_QUERY,
	SOUNDCLOUD_SHORT_HOST, YOUTUBE_HOSTS, YOUTUBE_SHORT_HOST as SHORT_HOST,
};
/// URL として扱う接頭辞 (小文字で比べる)。
const URL_SCHEMES: &[&str] = &["http://", "https://"];
/// 接頭辞の無い URL に補う接頭辞。
const DEFAULT_SCHEME: &str = "https://";
/// プレイリストの URL を組み立て直すときの基底。キャッシュの鍵を揃えるため、ホストを 1 つに寄せる。
const PLAYLIST_BASE: &str = "https://www.youtube.com/playlist";
/// 動画 ID を持つクエリ引数の名前。
const VIDEO_PARAM: &str = "v";
/// プレイリスト ID を持つクエリ引数の名前。
const LIST_PARAM: &str = "list";
/// Bandcamp のドメイン。この名前そのものか、`.` を前置きした名前で終わるホストを Bandcamp のものとみなす。
/// 曲とアルバムとして受け付けるのは、サブドメイン (アーティストの名前) のあるホストだけ。
const BANDCAMP_DOMAIN: &str = "bandcamp.com";
/// Bandcamp の曲のパスの接頭辞。後ろが 1 区間の識別名。
const BANDCAMP_TRACK_PREFIX: &str = "/track/";
/// Bandcamp のアルバムのパスの接頭辞。後ろが 1 区間の識別名。
const BANDCAMP_ALBUM_PREFIX: &str = "/album/";
/// Bandcamp の URL を組み立て直すときのスキーム。
const BANDCAMP_SCHEME: &str = "https";
/// SoundCloud の URL を組み立て直すときのスキーム。
const SOUNDCLOUD_SCHEME: &str = "https";
/// SoundCloud のプレイリストのパスで、利用者の名前の次に来る区間。
const SOUNDCLOUD_SETS_SEGMENT: &str = "sets";
/// SoundCloud のプレイリストのパスの区間の数 (`<利用者>/sets/<名前>`)。
const SOUNDCLOUD_SET_SEGMENTS: usize = 3;
/// SoundCloud の限定公開のプレイリストのパスの区間の数 (`<利用者>/sets/<名前>/s-<トークン>`)。
const SOUNDCLOUD_PRIVATE_SET_SEGMENTS: usize = SOUNDCLOUD_SET_SEGMENTS + 1;
/// SoundCloud のページのホストに付きうる接頭辞 (小文字)。正規形の `soundcloud.com` に寄せる。
const SOUNDCLOUD_PAGE_HOST_PREFIXES: [&str; 2] = ["www.", "m."];
/// ニコニコ動画の動画とマイリストのページのホスト (小文字)。
const NICONICO_PAGE_HOSTS: [&str; 4] = [
	"nicovideo.jp",
	"www.nicovideo.jp",
	"sp.nicovideo.jp",
	"embed.nicovideo.jp",
];
/// ニコニコ動画の短縮リンクのホスト。パスの先頭が動画 ID かマイリストの区間。
const NICONICO_SHORT_HOST: &str = "nico.ms";
/// ニコニコ動画の動画のパスの先頭の区間 (`/watch/<ID>`)。
const NICONICO_WATCH_SEGMENT: &str = "watch";
/// ニコニコ動画のショート動画のパスの先頭の区間 (`/shorts/<ID>`)。
const NICONICO_SHORTS_SEGMENT: &str = "shorts";
/// ニコニコ動画のマイリストのパスの区間 (`/mylist/<番号>`)。
const NICONICO_MYLIST_SEGMENT: &str = "mylist";
/// ニコニコ動画の利用者のページのパスの先頭の区間 (`/user/<番号>/mylist/<番号>`)。
const NICONICO_USER_SEGMENT: &str = "user";
/// 直リンクの URL の長さの上限 (バイト)。`#` 以降を除いた文字列に適用する。Embed の URL の上限に合わせる。
pub const MAX_DIRECT_URL_LEN: usize = 2048;
/// 動画のパス。
const WATCH_PATH: &str = "/watch";
/// プレイリストのパス。
const PLAYLIST_PATH: &str = "/playlist";
/// 後ろが動画 ID のパスの接頭辞 (ショート動画、配信とそのアーカイブ、埋め込み、古い形の埋め込み)。
const VIDEO_PATH_PREFIXES: [&str; 5] = ["/shorts/", "/live/", "/embed/", "/v/", "/e/"];
/// 埋め込みの再生リストのパス。`list` が再生リストの ID (動画 ID と同じ 11 文字のため先に見分ける)。
const EMBED_PLAYLIST_PATH: &str = "/embed/videoseries";

/// `?p` の引数の種類。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Query {
	/// 曲 1 件 (YouTube の動画、SoundCloud の曲、Bandcamp の曲、音声ファイルの直リンク)。
	Track(TrackKey),
	/// プレイリスト。YouTube は `https://www.youtube.com/playlist?list=...` に組み立て直した URL、
	/// Bandcamp のアルバムは正規化した URL (`https://<アーティスト>.bandcamp.com/album/<識別名>`)、
	/// SoundCloud のプレイリストは正規化した URL (`https://soundcloud.com/<利用者>/sets/<名前>`) を持つ。
	Playlist(String),
	/// 検索語 (前後の空白を除いたもの)。
	Search(String),
	/// 受け付けない URL。
	Unsupported,
	/// SoundCloud のホストだが、曲でもプレイリストでもない URL。
	SoundCloudUnsupported,
	/// SoundCloud の短縮リンク (`https://on.soundcloud.com/<コード>`)。行き先は問い合わせて決める。
	SoundCloudShortLink(Url),
	/// ニコニコ動画のホストだが、動画でもマイリストでもない URL。
	NiconicoUnsupported,
	/// 囲みと空白を除くと何も残らない引数 (`<>`、`< >` など)。検索しない。
	Empty,
}

/// `?p` の引数を分類する。
///
/// - 前後の空白と、Discord で埋め込みを抑える `<...>` の囲みを外し、囲みの内側の前後の空白も除いてから見る
/// - `http://` か `https://` で始まるもの、または空白を含まず YouTube かニコニコ動画のホストと `/` で始まるものを URL とみなす
///
/// # 引数
/// - `text`: `?p` の後ろの文字列
///
/// # 戻り値
/// 分類の結果。URL として解釈できない、または対応外の形なら `Unsupported`。何も残らなければ `Empty`
///
/// # 呼び出し例
/// ```
/// use watapachi_bot::guild::query::{classify, Query};
/// assert_eq!(classify("好きな曲"), Query::Search("好きな曲".to_string()));
/// assert_eq!(classify("< >"), Query::Empty);
/// ```
pub fn classify(text: &str) -> Query {
	let trimmed = text.trim();
	let text = trimmed
		.strip_prefix('<')
		.and_then(|t| t.strip_suffix('>'))
		.map_or(trimmed, str::trim);
	if text.is_empty() {
		return Query::Empty;
	}
	let lower = text.to_ascii_lowercase();
	if URL_SCHEMES.iter().any(|scheme| lower.starts_with(scheme)) {
		return Url::parse(text).map_or(Query::Unsupported, |url| classify_url(&url));
	}
	if !text.contains(char::is_whitespace) && starts_with_known_host(&lower) {
		return Url::parse(&format!("{DEFAULT_SCHEME}{text}"))
			.map_or(Query::Unsupported, |url| classify_url(&url));
	}
	Query::Search(text.to_owned())
}

/// 接頭辞の無い文字列が、既知のホストと `/` で始まるか。
///
/// # 引数
/// - `lower`: 小文字にした文字列
///
/// # 戻り値
/// 始まるなら true
fn starts_with_known_host(lower: &str) -> bool {
	YOUTUBE_HOSTS
		.iter()
		.chain(std::iter::once(&SHORT_HOST))
		.chain(std::iter::once(&NICONICO_SHORT_HOST))
		.chain(NICONICO_PAGE_HOSTS.iter())
		.any(|host| {
			lower
				.strip_prefix(host)
				.is_some_and(|rest| rest.starts_with('/'))
		})
}

/// 解釈済みの URL を分類する。
///
/// # 引数
/// - `url`: http または https の URL
///
/// # 戻り値
/// 曲、プレイリスト、または `Unsupported`。判定は YouTube、SoundCloud、ニコニコ動画、Bandcamp、直リンクの順
fn classify_url(url: &Url) -> Query {
	let Some(host) = url.host_str().map(str::to_ascii_lowercase) else {
		return Query::Unsupported;
	};
	if !is_youtube_host(&host) {
		if is_soundcloud_host(&host) {
			return classify_soundcloud(url, &host);
		}
		if is_niconico_host(&host) {
			return classify_niconico(url);
		}
		if is_bandcamp_domain(&host) {
			return classify_bandcamp(url);
		}
		return classify_direct(url);
	}
	if host == SHORT_HOST {
		let id = url.path_segments().and_then(|mut s| s.next()).unwrap_or("");
		return video(id);
	}
	let path = url.path().trim_end_matches('/');
	if path == WATCH_PATH {
		return param(url, VIDEO_PARAM).map_or(Query::Unsupported, |id| video(&id));
	}
	if path == PLAYLIST_PATH || path == EMBED_PLAYLIST_PATH {
		return match param(url, LIST_PARAM) {
			Some(list) if is_id_text(&list) => {
				Query::Playlist(format!("{PLAYLIST_BASE}?{LIST_PARAM}={list}"))
			}
			_ => Query::Unsupported,
		};
	}
	VIDEO_PATH_PREFIXES
		.iter()
		.find_map(|prefix| path.strip_prefix(prefix))
		.map_or(Query::Unsupported, video)
}

/// SoundCloud のページのホスト (`soundcloud.com`、`www.`、`m.`) か。
///
/// # 引数
/// - `host`: 小文字にしたホスト名
///
/// # 戻り値
/// 曲とプレイリストのページを持つホストなら true
fn is_soundcloud_page_host(host: &str) -> bool {
	host == SOUNDCLOUD_HOST
		|| SOUNDCLOUD_PAGE_HOST_PREFIXES.iter().any(|prefix| {
			host.strip_prefix(prefix)
				.is_some_and(|rest| rest == SOUNDCLOUD_HOST)
		})
}

/// SoundCloud のホスト (ページ、番号つきの曲、短縮リンク) か。直リンクと見分けるのに使う。
///
/// # 引数
/// - `host`: 小文字にしたホスト名
///
/// # 戻り値
/// SoundCloud のホストなら true
fn is_soundcloud_host(host: &str) -> bool {
	is_soundcloud_page_host(host) || host == SOUNDCLOUD_API_HOST || host == SOUNDCLOUD_SHORT_HOST
}

/// ニコニコ動画のホスト (ページ、短縮リンク) か。直リンクと見分けるのに使う。
///
/// # 引数
/// - `host`: 小文字にしたホスト名
///
/// # 戻り値
/// ニコニコ動画のホストなら true
fn is_niconico_host(host: &str) -> bool {
	host == NICONICO_SHORT_HOST || NICONICO_PAGE_HOSTS.contains(&host)
}

/// ニコニコ動画の動画の URL を、曲の識別子にそろえる。
///
/// - ページのホストでは `/watch/<ID>` と `/shorts/<ID>`、`nico.ms` では `/<ID>` を動画とみなす
/// - ID は小文字にし、`sm`・`so`・`nm` + 数字の形だけを受ける。クエリと `#` 以降は捨てる
/// - 認証情報つきの URL と、ホストがニコニコ動画でない URL は受けない
///
/// # 引数
/// - `url`: 解釈済みの URL
///
/// # 戻り値
/// `https://www.nicovideo.jp/watch/<ID>` の曲の識別子。動画の URL でなければ None
///
/// # 呼び出し例
/// ```
/// use url::Url;
/// use watapachi_bot::guild::query::normalize_niconico_video;
/// let url = Url::parse("https://nico.ms/sm9?ref=x").unwrap();
/// let key = normalize_niconico_video(&url).map(|k| k.0);
/// assert_eq!(key.as_deref(), Some("https://www.nicovideo.jp/watch/sm9"));
/// ```
pub fn normalize_niconico_video(url: &Url) -> Option<TrackKey> {
	if !url.username().is_empty() || url.password().is_some() {
		return None;
	}
	let host = url.host_str()?.to_ascii_lowercase();
	let segments = url_path_segments(url);
	let id = if host == NICONICO_SHORT_HOST {
		match segments.as_slice() {
			[id] => *id,
			_ => return None,
		}
	} else if NICONICO_PAGE_HOSTS.contains(&host.as_str()) {
		match segments.as_slice() {
			[kind, id] if *kind == NICONICO_WATCH_SEGMENT || *kind == NICONICO_SHORTS_SEGMENT => {
				*id
			}
			_ => return None,
		}
	} else {
		return None;
	};
	let id = id.to_ascii_lowercase();
	is_niconico_video_id(&id).then(|| TrackKey(format!("{NICONICO_WATCH_PREFIX}{id}")))
}

/// ニコニコ動画のマイリストの URL を、正規の形の文字列にする。
///
/// - ページのホストでは `/mylist/<番号>` と `/user/<番号>/mylist/<番号>`、`nico.ms` では `/mylist/<番号>` を受ける
/// - 番号は 1 桁以上の ASCII の数字。クエリと `#` 以降は捨てる。認証情報つきの URL は受けない
///
/// # 引数
/// - `url`: 解釈済みの URL
///
/// # 戻り値
/// `https://www.nicovideo.jp/mylist/<番号>`。マイリストの URL でなければ None
///
/// # 呼び出し例
/// ```
/// use url::Url;
/// use watapachi_bot::guild::query::normalize_niconico_mylist;
/// let url = Url::parse("https://nico.ms/mylist/3291521").unwrap();
/// let list = normalize_niconico_mylist(&url);
/// assert_eq!(list.as_deref(), Some("https://www.nicovideo.jp/mylist/3291521"));
/// ```
pub fn normalize_niconico_mylist(url: &Url) -> Option<String> {
	if !url.username().is_empty() || url.password().is_some() {
		return None;
	}
	let host = url.host_str()?.to_ascii_lowercase();
	let segments = url_path_segments(url);
	let number = if host == NICONICO_SHORT_HOST {
		match segments.as_slice() {
			[kind, number] if *kind == NICONICO_MYLIST_SEGMENT => *number,
			_ => return None,
		}
	} else if NICONICO_PAGE_HOSTS.contains(&host.as_str()) {
		match segments.as_slice() {
			[kind, number] if *kind == NICONICO_MYLIST_SEGMENT => *number,
			[user, owner, kind, number]
				if *user == NICONICO_USER_SEGMENT
					&& is_digits(owner)
					&& *kind == NICONICO_MYLIST_SEGMENT =>
			{
				*number
			}
			_ => return None,
		}
	} else {
		return None;
	};
	is_digits(number).then(|| format!("{NICONICO_MYLIST_PREFIX}{number}"))
}

/// 1 桁以上の ASCII の数字だけの文字列か。
///
/// # 引数
/// - `text`: 調べる文字列
///
/// # 戻り値
/// 数字だけで空でなければ true
fn is_digits(text: &str) -> bool {
	!text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

/// ニコニコ動画の URL を分類する。
///
/// # 引数
/// - `url`: ニコニコ動画のホストの URL (呼び出し側で `is_niconico_host` を確かめたもの)
///
/// # 戻り値
/// 動画なら `Track`、マイリストなら `Playlist`。それ以外 (認証情報つき、長すぎる URL を含む) は
/// `NiconicoUnsupported`。`nico.ms` は通信せずにパスだけで決める
fn classify_niconico(url: &Url) -> Query {
	if url.as_str().len() > MAX_DIRECT_URL_LEN {
		return Query::NiconicoUnsupported;
	}
	if let Some(key) = normalize_niconico_video(url) {
		return Query::Track(key);
	}
	normalize_niconico_mylist(url).map_or(Query::NiconicoUnsupported, Query::Playlist)
}

/// SoundCloud の曲の URL を、キャッシュの鍵にできる形にそろえる。
///
/// - 曲のページの形 (`/<利用者>/<曲>`、限定公開は `/<利用者>/<曲>/s-<トークン>`) は、
///   `https://soundcloud.com/...` にし、`www.` と `m.` を除き、クエリと `#` 以降を除く (パスの大小は保つ)
/// - 番号の形 (`api-v2.soundcloud.com/tracks/<数字>`) は、クエリのうち `secret_token` だけを残す。
///   値が `s-<トークン>` の形でなければ残さない (ワーカーの URL の検査が通す形だけを鍵に入れる)
/// - 利用者や曲の名前が予約語のもの、それ以外の形は None
///
/// # 引数
/// - `url`: 解釈済みの URL
///
/// # 戻り値
/// 曲の鍵。SoundCloud の曲の URL でなければ None
///
/// # 呼び出し例
/// ```
/// use url::Url;
/// use watapachi_bot::guild::query::normalize_soundcloud_track;
/// let url = Url::parse("https://www.soundcloud.com/Forss/flickermood?si=x").unwrap();
/// let key = normalize_soundcloud_track(&url).map(|k| k.0);
/// assert_eq!(key.as_deref(), Some("https://soundcloud.com/Forss/flickermood"));
/// ```
pub fn normalize_soundcloud_track(url: &Url) -> Option<TrackKey> {
	let host = url.host_str()?.to_ascii_lowercase();
	let segments = url_path_segments(url);
	if host == SOUNDCLOUD_API_HOST {
		if !is_soundcloud_api_segments(&segments) {
			return None;
		}
		let mut key = Url::parse(&format!(
			"{SOUNDCLOUD_SCHEME}://{SOUNDCLOUD_API_HOST}/{}",
			segments.join("/")
		))
		.ok()?;
		let secret = url.query_pairs().find(|(name, value)| {
			name == SOUNDCLOUD_SECRET_QUERY && is_soundcloud_private_segment(value)
		});
		if let Some((name, value)) = secret {
			key.query_pairs_mut().append_pair(&name, &value);
		}
		return Some(TrackKey(key.into()));
	}
	if !is_soundcloud_page_host(&host) || !is_soundcloud_track_segments(&segments) {
		return None;
	}
	Some(TrackKey(format!(
		"{SOUNDCLOUD_SCHEME}://{SOUNDCLOUD_HOST}/{}",
		segments.join("/")
	)))
}

/// SoundCloud のプレイリストの URL を、正規の形の文字列にする。
///
/// - `/<利用者>/sets/<名前>`、限定公開は `/<利用者>/sets/<名前>/s-<トークン>` の形だけを受ける
/// - `https://soundcloud.com/...` にし、`www.` と `m.` を除き、クエリと `#` 以降を除く
/// - 利用者が予約語のもの (`discover/sets/...` など)、それ以外の形は None
///
/// # 引数
/// - `url`: 解釈済みの URL
///
/// # 戻り値
/// 正規の URL。SoundCloud のプレイリストでなければ None
///
/// # 呼び出し例
/// ```
/// use url::Url;
/// use watapachi_bot::guild::query::normalize_soundcloud_set;
/// let url = Url::parse("https://m.soundcloud.com/leviryan/sets/out-of-spite?x=1").unwrap();
/// let set = normalize_soundcloud_set(&url);
/// assert_eq!(set.as_deref(), Some("https://soundcloud.com/leviryan/sets/out-of-spite"));
/// ```
pub fn normalize_soundcloud_set(url: &Url) -> Option<String> {
	let host = url.host_str()?.to_ascii_lowercase();
	if !is_soundcloud_page_host(&host) {
		return None;
	}
	let segments = url_path_segments(url);
	let shape_ok = match segments.len() {
		SOUNDCLOUD_SET_SEGMENTS => true,
		SOUNDCLOUD_PRIVATE_SET_SEGMENTS => {
			is_soundcloud_private_segment(segments[SOUNDCLOUD_SET_SEGMENTS])
		}
		_ => false,
	};
	if !shape_ok
		|| segments[1] != SOUNDCLOUD_SETS_SEGMENT
		|| !is_soundcloud_name(segments[0])
		|| !is_soundcloud_name(segments[2])
		|| SOUNDCLOUD_RESERVED.contains(&segments[0])
	{
		return None;
	}
	Some(format!(
		"{SOUNDCLOUD_SCHEME}://{SOUNDCLOUD_HOST}/{}",
		segments.join("/")
	))
}

/// SoundCloud の URL を分類する。
///
/// # 引数
/// - `url`: SoundCloud のホストの URL
/// - `host`: 小文字にしたホスト名
///
/// # 戻り値
/// 曲なら `Track`、プレイリストなら `Playlist`、`on.soundcloud.com/<コード>` なら `SoundCloudShortLink`、
/// それ以外 (番号つきの曲の URL を利用者が書いたもの、認証情報つき、長すぎる URL を含む) は `SoundCloudUnsupported`
fn classify_soundcloud(url: &Url, host: &str) -> Query {
	if host == SOUNDCLOUD_API_HOST
		|| !url.username().is_empty()
		|| url.password().is_some()
		|| url.as_str().len() > MAX_DIRECT_URL_LEN
	{
		return Query::SoundCloudUnsupported;
	}
	if host == SOUNDCLOUD_SHORT_HOST {
		return match url_path_segments(url).as_slice() {
			[code] if is_soundcloud_name(code) => Url::parse(&format!(
				"{SOUNDCLOUD_SCHEME}://{SOUNDCLOUD_SHORT_HOST}/{code}"
			))
			.map_or(Query::SoundCloudUnsupported, Query::SoundCloudShortLink),
			_ => Query::SoundCloudUnsupported,
		};
	}
	if let Some(key) = normalize_soundcloud_track(url) {
		return Query::Track(key);
	}
	normalize_soundcloud_set(url).map_or(Query::SoundCloudUnsupported, Query::Playlist)
}

/// Bandcamp のドメインのホストか (サブドメインの有無を問わない)。直リンクと見分けるのに使う。
///
/// # 引数
/// - `host`: 小文字にしたホスト名
///
/// # 戻り値
/// `bandcamp.com` か、`.bandcamp.com` で終わるなら true
fn is_bandcamp_domain(host: &str) -> bool {
	host == BANDCAMP_DOMAIN || is_bandcamp_artist_host(host)
}

/// Bandcamp のアーティストのホスト (`<サブドメイン>.bandcamp.com`) か。曲とアルバムはこのホストだけにある。
///
/// # 引数
/// - `host`: 小文字にしたホスト名
///
/// # 戻り値
/// `.bandcamp.com` の前に空でない名前があれば true。`bandcamp.com` そのものは false
fn is_bandcamp_artist_host(host: &str) -> bool {
	host.strip_suffix(BANDCAMP_DOMAIN)
		.and_then(|rest| rest.strip_suffix('.'))
		.is_some_and(|label| !label.is_empty())
}

/// Bandcamp の URL のうち `<prefix><識別名>` の形のものを、正規の形の文字列にする。
///
/// # 引数
/// - `url`: Bandcamp のホストの URL
/// - `prefix`: パスの接頭辞 (`/track/` か `/album/`)
///
/// # 戻り値
/// `https`、小文字のホスト、パスだけの文字列 (クエリと `#` 以降を除く)。形が違えば None
fn normalize_bandcamp(url: &Url, prefix: &str) -> Option<String> {
	let host = url.host_str()?.to_ascii_lowercase();
	if !is_bandcamp_artist_host(&host) {
		return None;
	}
	let slug = url.path().trim_end_matches('/').strip_prefix(prefix)?;
	if slug.is_empty() || slug.contains('/') {
		return None;
	}
	Some(format!("{BANDCAMP_SCHEME}://{host}{prefix}{slug}"))
}

/// Bandcamp の曲の URL を、キャッシュの鍵にできる形にそろえる。
///
/// - `https` にし、ホストを小文字にし、クエリと `#` 以降を除く
/// - ホストが `<サブドメイン>.bandcamp.com` で、`/track/<識別名>` の形でなければ None
///
/// # 引数
/// - `url`: 解釈済みの URL
///
/// # 戻り値
/// 曲の鍵。Bandcamp の曲の URL でなければ None
///
/// # 呼び出し例
/// ```
/// use url::Url;
/// use watapachi_bot::guild::query::normalize_bandcamp_track;
/// let url = Url::parse("http://A.bandcamp.com/track/x?y=1").unwrap();
/// let key = normalize_bandcamp_track(&url).map(|k| k.0);
/// assert_eq!(key.as_deref(), Some("https://a.bandcamp.com/track/x"));
/// ```
pub fn normalize_bandcamp_track(url: &Url) -> Option<TrackKey> {
	normalize_bandcamp(url, BANDCAMP_TRACK_PREFIX).map(TrackKey)
}

/// Bandcamp の URL を分類する。
///
/// # 引数
/// - `url`: Bandcamp のホストの URL
///
/// # 戻り値
/// 曲なら `Track`、アルバムなら `Playlist`、それ以外 (サブドメインの無い `bandcamp.com` を含む) は `Unsupported`
fn classify_bandcamp(url: &Url) -> Query {
	if let Some(key) = normalize_bandcamp_track(url) {
		return Query::Track(key);
	}
	normalize_bandcamp(url, BANDCAMP_ALBUM_PREFIX).map_or(Query::Unsupported, Query::Playlist)
}

/// 音声ファイルの直リンクとして分類する。
///
/// # 引数
/// - `url`: YouTube でも Bandcamp でもない http か https の URL
///
/// # 戻り値
/// `#` 以降を除いた URL を鍵にした `Track`。認証情報つき、または長すぎれば `Unsupported`
fn classify_direct(url: &Url) -> Query {
	if !url.username().is_empty() || url.password().is_some() {
		return Query::Unsupported;
	}
	let mut url = url.clone();
	url.set_fragment(None);
	if url.as_str().len() > MAX_DIRECT_URL_LEN {
		return Query::Unsupported;
	}
	Query::Track(TrackKey(url.into()))
}

/// クエリ引数の最初の値を返す。
///
/// # 引数
/// - `url`: 対象の URL
/// - `name`: 引数の名前
///
/// # 戻り値
/// 値。無ければ None
fn param(url: &Url, name: &str) -> Option<String> {
	url.query_pairs()
		.find(|(key, _)| key == name)
		.map(|(_, value)| value.into_owned())
}

/// 動画 ID として正しければ `Video`、正しくなければ `Unsupported` を返す。
///
/// # 引数
/// - `id`: 動画 ID の候補
///
/// # 戻り値
/// 分類の結果
fn video(id: &str) -> Query {
	if is_video_id(id) {
		Query::Track(TrackKey(id.to_owned()))
	} else {
		Query::Unsupported
	}
}

/// YouTube の ID に使われる文字 (英数字、`-`、`_`) だけでできた、空でない文字列か。
///
/// # 引数
/// - `text`: 調べる文字列
///
/// # 戻り値
/// 条件を満たせば true
fn is_id_text(text: &str) -> bool {
	!text.is_empty()
		&& text
			.bytes()
			.all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

#[cfg(test)]
mod tests {
	use super::*;

	const ID: &str = "dQw4w9WgXcQ";

	fn video_of(id: &str) -> Query {
		Query::Track(TrackKey(id.to_string()))
	}

	#[test]
	fn watch_urls_on_every_host_are_videos() {
		for host in YOUTUBE_HOSTS {
			let text = format!("https://{host}/watch?v={ID}");
			assert_eq!(classify(&text), video_of(ID), "{text}");
		}
		assert_eq!(
			classify(&format!("http://www.youtube.com/watch?v={ID}&t=30s")),
			video_of(ID)
		);
	}

	#[test]
	fn short_and_shorts_urls_are_videos() {
		assert_eq!(classify(&format!("https://youtu.be/{ID}")), video_of(ID));
		assert_eq!(
			classify(&format!("https://youtu.be/{ID}?si=abc")),
			video_of(ID)
		);
		assert_eq!(
			classify(&format!("https://www.youtube.com/shorts/{ID}")),
			video_of(ID)
		);
	}

	/// 配信 (アーカイブを含む)・埋め込み・古い形の埋め込みの URL も動画として受けること。
	#[test]
	fn live_and_embed_urls_are_videos() {
		for path in ["live", "embed", "v", "e"] {
			assert_eq!(
				classify(&format!("https://www.youtube.com/{path}/{ID}?si=abc")),
				video_of(ID),
				"{path}"
			);
		}
		assert_eq!(
			classify(&format!("https://m.youtube.com/live/{ID}/")),
			video_of(ID)
		);
		// 埋め込みの再生リストは再生リストとして受ける
		assert_eq!(
			classify("https://www.youtube.com/embed/videoseries?list=PLabc"),
			Query::Playlist("https://www.youtube.com/playlist?list=PLabc".to_string())
		);
		// list の無い埋め込みの再生リストと、ID の後ろに区間が続く形は受けない
		for text in [
			"https://www.youtube.com/embed/videoseries",
			&format!("https://www.youtube.com/live/{ID}/extra"),
			"https://www.youtube.com/live/",
		] {
			assert_eq!(classify(text), Query::Unsupported, "{text}");
		}
	}

	#[test]
	fn playlist_url_is_rebuilt_on_one_host() {
		let expected =
			Query::Playlist("https://www.youtube.com/playlist?list=PLabc_-1".to_string());
		assert_eq!(
			classify("https://music.youtube.com/playlist?list=PLabc_-1&si=x"),
			expected
		);
		assert_eq!(
			classify("https://www.youtube.com/playlist?list=PLabc_-1"),
			expected
		);
	}

	#[test]
	fn watch_with_list_plays_only_the_video() {
		assert_eq!(
			classify(&format!(
				"https://www.youtube.com/watch?v={ID}&list=PLabc&index=3"
			)),
			video_of(ID)
		);
	}

	#[test]
	fn other_urls_are_unsupported() {
		for text in [
			"https://www.youtube.com/@channel",
			"https://www.youtube.com/watch",
			"https://www.youtube.com/watch?v=short",
			"https://www.youtube.com/playlist",
			"https://www.youtube.com/playlist?list=bad%20id",
			"https://youtu.be/",
			"https://",
		] {
			assert_eq!(classify(text), Query::Unsupported, "{text}");
		}
	}

	#[test]
	fn non_youtube_hosts_are_direct_tracks() {
		for text in [
			"https://example.com/watch?v=dQw4w9WgXcQ",
			"https://notyoutube.com/watch?v=dQw4w9WgXcQ",
		] {
			assert_eq!(
				classify(text),
				Query::Track(TrackKey(text.to_string())),
				"{text}"
			);
		}
	}

	#[test]
	fn bandcamp_track_and_album_urls_are_classified() {
		assert_eq!(
			classify("https://Artist.bandcamp.com/track/song?from=x#t"),
			Query::Track(TrackKey("https://artist.bandcamp.com/track/song".into()))
		);
		assert_eq!(
			classify("https://artist.bandcamp.com/album/ep?x=1"),
			Query::Playlist("https://artist.bandcamp.com/album/ep".into())
		);
		assert_eq!(
			classify("https://artist.bandcamp.com/music"),
			Query::Unsupported
		);
		assert_eq!(
			classify("https://bandcamp.com/radio?show=1"),
			Query::Unsupported
		);
	}

	#[test]
	fn bandcamp_pages_need_an_artist_subdomain() {
		// サブドメインの無い bandcamp.com は曲として受け付けず、直リンクにもしない
		for text in [
			"https://bandcamp.com/track/x",
			"https://bandcamp.com/album/x",
			"https://BANDCAMP.com/track/x",
		] {
			assert_eq!(classify(text), Query::Unsupported, "{text}");
		}
		// 末尾が一致するだけの別ドメインは直リンク
		assert_eq!(
			classify("https://evilbandcamp.com/track/x"),
			Query::Track(TrackKey("https://evilbandcamp.com/track/x".into()))
		);
		let bare = Url::parse("https://bandcamp.com/track/x").unwrap();
		assert_eq!(normalize_bandcamp_track(&bare), None);
	}

	#[test]
	fn soundcloud_urls_are_classified() {
		assert_eq!(
			classify("https://www.SoundCloud.com/Forss/flickermood?si=x#t=1"),
			Query::Track(TrackKey("https://soundcloud.com/Forss/flickermood".into()))
		);
		assert_eq!(
			classify("https://soundcloud.com/leviryan/sets/out-of-spite"),
			Query::Playlist("https://soundcloud.com/leviryan/sets/out-of-spite".into())
		);
		assert_eq!(
			classify("https://m.soundcloud.com/leviryan/sets/out-of-spite/s-Tok?x=1"),
			Query::Playlist("https://soundcloud.com/leviryan/sets/out-of-spite/s-Tok".into())
		);
		for url in [
			"https://soundcloud.com/forss",
			"https://soundcloud.com/forss/likes",
			"https://soundcloud.com/forss/sets",
			"https://soundcloud.com/discover/sets/charts-top:all-music:de",
			"https://soundcloud.com/forss/flickermood/extra",
			"https://api-v2.soundcloud.com/tracks/1",
			"https://on.soundcloud.com/",
			"https://on.soundcloud.com/a.b",
			"https://soundcloud.com/a.b/c",
			"https://soundcloud.com/a/c%20d",
			"https://soundcloud.com/x:y/z",
			"https://soundcloud.com/forss/flickermood/s-",
			"https://soundcloud.com/forss/flickermood/s-a.b",
			"https://soundcloud.com/leviryan/sets/out%20of",
			"https://soundcloud.com/leviryan/sets/out-of-spite/s-",
			"https://user@soundcloud.com/forss/flickermood",
			"https://user:pw@soundcloud.com/forss/flickermood",
		] {
			assert_eq!(classify(url), Query::SoundCloudUnsupported, "{url}");
		}
		assert!(matches!(
			classify("https://on.soundcloud.com/AbCd1?x=1"),
			Query::SoundCloudShortLink(url) if url.as_str() == "https://on.soundcloud.com/AbCd1"
		));
		let long = format!(
			"https://soundcloud.com/forss/{}",
			"a".repeat(MAX_DIRECT_URL_LEN)
		);
		assert_eq!(classify(&long), Query::SoundCloudUnsupported);
		// 末尾の / があっても同じ鍵になる
		assert_eq!(
			classify("https://soundcloud.com/forss/flickermood/"),
			classify("https://soundcloud.com/forss/flickermood")
		);
		// 接頭辞の無い文字列は今までどおり検索
		assert_eq!(
			classify("soundcloud.com/forss/flickermood"),
			Query::Search("soundcloud.com/forss/flickermood".into())
		);
		// YouTube の判定は変わらない
		assert!(
			matches!(classify("https://youtu.be/jNQXAC9IVRw"), Query::Track(k) if k.0 == "jNQXAC9IVRw")
		);
	}

	#[test]
	fn soundcloud_track_keys_are_normalized() {
		let cases = [
			(
				"https://soundcloud.com/forss/flickermood",
				"https://soundcloud.com/forss/flickermood",
			),
			(
				"https://www.SoundCloud.com/Forss/flickermood?si=x#t=1",
				"https://soundcloud.com/Forss/flickermood",
			),
			(
				"https://m.soundcloud.com/forss/flickermood",
				"https://soundcloud.com/forss/flickermood",
			),
			(
				"https://soundcloud.com/forss/flickermood/s-AbC123",
				"https://soundcloud.com/forss/flickermood/s-AbC123",
			),
			(
				"https://api-v2.soundcloud.com/tracks/1378971022",
				"https://api-v2.soundcloud.com/tracks/1378971022",
			),
			(
				"https://api-v2.soundcloud.com/tracks/1378971022?secret_token=s-XyZ&x=1",
				"https://api-v2.soundcloud.com/tracks/1378971022?secret_token=s-XyZ",
			),
			// s-<トークン> の形でない値は鍵に入れない
			(
				"https://api-v2.soundcloud.com/tracks/1378971022?secret_token=abc",
				"https://api-v2.soundcloud.com/tracks/1378971022",
			),
			(
				"https://api-v2.soundcloud.com/tracks/1378971022?secret_token=s-",
				"https://api-v2.soundcloud.com/tracks/1378971022",
			),
			(
				"https://api-v2.soundcloud.com/tracks/1378971022?secret_token=s-a%2Fb",
				"https://api-v2.soundcloud.com/tracks/1378971022",
			),
			(
				"https://api-v2.soundcloud.com/tracks/1378971022?secret_token=bad&secret_token=s-Ok1",
				"https://api-v2.soundcloud.com/tracks/1378971022?secret_token=s-Ok1",
			),
		];
		for (input, expected) in cases {
			let key = normalize_soundcloud_track(&Url::parse(input).unwrap());
			assert_eq!(
				key.as_ref().map(|k| k.0.as_str()),
				Some(expected),
				"{input}"
			);
			assert_eq!(key.unwrap().kind(), crate::domain::TrackKind::SoundCloud);
		}
		for input in [
			"https://soundcloud.com/forss",
			"https://soundcloud.com/forss/likes",
			"https://api-v2.soundcloud.com/tracks/abc",
			"https://example.com/forss/flickermood",
		] {
			assert_eq!(
				normalize_soundcloud_track(&Url::parse(input).unwrap()),
				None,
				"{input}"
			);
		}
	}

	#[test]
	fn other_http_urls_are_direct_tracks() {
		assert_eq!(
			classify("<https://example.com/a%20b.mp3?sig=1#frag>"),
			Query::Track(TrackKey("https://example.com/a%20b.mp3?sig=1".into()))
		);
		assert_eq!(
			classify("http://example.com/a.flac"),
			Query::Track(TrackKey("http://example.com/a.flac".into()))
		);
	}

	#[test]
	fn urls_with_credentials_or_too_long_are_unsupported() {
		assert_eq!(
			classify("https://user:pass@example.com/a.mp3"),
			Query::Unsupported
		);
		let long = format!("https://example.com/{}", "a".repeat(MAX_DIRECT_URL_LEN));
		assert_eq!(classify(&long), Query::Unsupported);
	}

	#[test]
	fn bare_non_youtube_host_is_a_search() {
		assert_eq!(
			classify("example.com/a.mp3"),
			Query::Search("example.com/a.mp3".to_string())
		);
	}

	#[test]
	fn plain_text_is_search() {
		assert_eq!(
			classify("  Artist: Song  "),
			Query::Search("Artist: Song".to_string())
		);
		assert_eq!(
			classify("youtube.com の曲"),
			Query::Search("youtube.com の曲".to_string())
		);
	}

	#[test]
	fn empty_text_after_brackets_is_not_searched() {
		for text in ["<>", "< >", "  <  >  ", "", "   "] {
			assert_eq!(classify(text), Query::Empty, "{text:?}");
		}
		assert_eq!(classify("< 曲名 >"), Query::Search("曲名".to_string()));
	}

	#[test]
	fn url_forms_without_scheme_or_in_brackets_are_accepted() {
		assert_eq!(classify(&format!("<https://youtu.be/{ID}>")), video_of(ID));
		assert_eq!(
			classify(&format!("www.youtube.com/watch?v={ID}")),
			video_of(ID)
		);
		assert_eq!(classify(&format!("youtu.be/{ID}")), video_of(ID));
		assert_eq!(
			classify(&format!("HTTPS://WWW.YOUTUBE.COM/watch?v={ID}")),
			video_of(ID)
		);
	}

	#[test]
	fn niconico_query_classification() {
		let watch = Query::Track(TrackKey("https://www.nicovideo.jp/watch/sm9".into()));
		for text in [
			"https://www.nicovideo.jp/watch/sm9",
			"https://NICOVIDEO.jp/watch/SM9?ref=x#a",
			"https://sp.nicovideo.jp/watch/sm9",
			"https://embed.nicovideo.jp/watch/sm9",
			"https://www.nicovideo.jp/shorts/sm9",
			"https://nico.ms/sm9",
			"<https://nico.ms/sm9>",
			"http://www.nicovideo.jp/watch/sm9",
			"nico.ms/sm9",
			"sp.nicovideo.jp/watch/sm9",
		] {
			assert_eq!(classify(text), watch, "{text}");
		}
		let mylist = Query::Playlist("https://www.nicovideo.jp/mylist/3291521".into());
		for text in [
			"https://www.nicovideo.jp/mylist/3291521",
			"https://www.nicovideo.jp/user/317063/mylist/3291521",
			"https://nico.ms/mylist/3291521",
			"www.nicovideo.jp/mylist/3291521",
		] {
			assert_eq!(classify(text), mylist, "{text}");
		}
		for text in [
			"https://nico.ms/l/sm9",
			"nico.ms/l/sm9",
			"https://www.nicovideo.jp/watch/lv123",
			"https://www.nicovideo.jp/series/1",
			"https://www.nicovideo.jp/user/317063",
			"https://www.nicovideo.jp/my/mylist",
			"https://www.nicovideo.jp/tag/x",
			"https://user@www.nicovideo.jp/watch/sm9",
		] {
			assert_eq!(classify(text), Query::NiconicoUnsupported, "{text}");
		}
		let key = normalize_niconico_video(&Url::parse("https://nico.ms/so123").unwrap());
		assert_eq!(
			key.map(|k| k.kind()),
			Some(crate::domain::TrackKind::Niconico)
		);
		assert_eq!(
			normalize_niconico_video(&Url::parse("https://example.com/watch/sm9").unwrap()),
			None
		);
	}
}
