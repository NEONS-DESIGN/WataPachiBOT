"""
ワーカープロトコルの定数とエラー分類。
- 定義の正は protocol/worker-protocol.json。ここの定数は試験で一致を確かめる
- ワーカー本体 (worker.py) と試験から読み込む
"""
import re
from collections.abc import Sequence
from urllib.parse import urlparse

# 操作名。protocol.json の ops と同じ順序にする
OPS: tuple[str, ...] = ("resolve", "flat_playlist", "search", "ping", "warm")

# エラーコード。protocol.json の error_codes と同じ順序にする
ERROR_CODES: tuple[str, ...] = ("not_found", "private", "geo_blocked", "age_restricted", "rate_limited", "unsupported_url", "internal", "preview", "drm", "paid", "upcoming")

# ボット判定 ("Sign in to confirm you're not a bot") の文言。rate_limited の規則の一部で、
# 予備設定 (TLS 偽装) で取り直すかの判定 (is_bot_check) にも使う
BOT_CHECK_PATTERN = r"not a bot"

# 例外メッセージからエラーコードへの対応。上から順に判定する
ERROR_PATTERNS: tuple[tuple[str, str], ...] = (
	# 年齢制限の文言は "sign in to confirm your age" のため、レート制限より先に判定する
	("age_restricted", r"confirm your age|age.?restrict|inappropriate for some users"),
	("rate_limited", rf"rate.?limit|too many requests|http error 429|{BOT_CHECK_PATTERN}"),
	# YouTube のメンバー限定。再生画面の文言 "Join this channel to get access to members-only content like this video..."
	("paid", r"members-only|channel's members|join this channel"),
	# YouTube の公開前 (配信予定、プレミア)。"This live event will begin in ..."・"Premieres in ..."・"Premiere will begin shortly"
	("upcoming", r"live event will begin|premieres in|premiere will begin"),
	("private", r"private video|video is private"),
	# yt-dlp の YouTube の地域制限は "The uploader has not made this video available in your country"
	# (動画の再生画面の文言をそのまま使う)。既定の文言は "...not available from your location due to geo restriction"
	(
		"geo_blocked",
		r"not available in your country|not made this video available in your country"
		r"|not available from your location|geo.?restrict|blocked it in your country",
	),
	# 形式の指定に合う音声が無いのは動画の有無と関係が無い。not_found の "not available" より先に internal にする
	("internal", r"requested format is not available"),
	("not_found", r"video unavailable|video is unavailable|has been removed|does not exist|not available|http error 404|incomplete youtube id"),
)


def classify_error(message: str) -> str:
	"""
	例外メッセージをエラーコードへ分類する。

	Args:
		message: yt-dlp の例外メッセージ
	Returns:
		ERROR_CODES のいずれか。どれにも一致しなければ "internal"
	Raises:
		なし
	Example:
		classify_error("ERROR: Private video") -> "private"
	"""
	lowered = message.lower()
	for code, pattern in ERROR_PATTERNS:
		if re.search(pattern, lowered):
			return code
	return "internal"


# DRM 保護の文言。SoundCloud の解決と一覧の失敗にだけ当てる (drm の応答は SoundCloud だけが返す)
# - YouTube の DRM の動画は ERROR_PATTERNS のどれにも当たらず internal になり、予備設定で取り直す
DRM_PATTERN = r"drm protected"


def is_drm_protected(message: str) -> bool:
	"""
	例外メッセージが DRM 保護の失敗か。SoundCloud の解決と一覧の失敗の判定にだけ使う。

	Args:
		message: yt-dlp の例外メッセージ
	Returns:
		DRM_PATTERN を含むなら True
	Raises:
		なし
	Example:
		is_drm_protected("ERROR: [soundcloud] 1: This video is DRM protected") -> True
	"""
	return re.search(DRM_PATTERN, message.lower()) is not None


# ニコニコ動画の有料・会員限定の失敗の文言。ニコニコ動画の解決と一覧の失敗にだけ当てる (ERROR_PATTERNS には入れない)
# - yt-dlp がログインを求める失敗として出す、プレミアム会員限定・有料 (PPV)・チャンネル会員限定の文言
PAID_PATTERN = r"premium members only|ppv video, payment information required|channel members only"
# ニコニコ動画のセンシティブな動画の文言。ログインが要る、または表示の設定が要るときに出る (age_restricted にする)
SENSITIVE_PATTERN = r"sensitive content"
# ニコニコ動画の有料動画 (PPV など) で、ゲストには形式が出ないときの yt-dlp の失敗の文言。ニコニコ動画の経路だけで paid にする
NO_FORMATS_PATTERN = r"no video formats found"
# 投稿者が非公開にした動画 (yt-dlp の HIDDEN_VIDEO) の文言。ニコニコ動画だけ private にする (汎用の分類は not_found)
HIDDEN_PATTERN = r"set to private"


def is_paid_restriction(message: str) -> bool:
	"""
	例外メッセージが有料・会員限定の失敗か。ニコニコ動画の解決と一覧の失敗の判定にだけ使う。

	Args:
		message: yt-dlp の例外メッセージ
	Returns:
		PAID_PATTERN のどれかを含むなら True
	Raises:
		なし
	Example:
		is_paid_restriction("ERROR: [niconico] sm1: Premium members only") -> True
	"""
	return re.search(PAID_PATTERN, message.lower()) is not None


def classify_niconico_error(message: str) -> str:
	"""
	ニコニコ動画の取得の失敗をエラーコードへ分類する。
	- 有料・会員限定と、形式が見つからない失敗 (NO_FORMATS_PATTERN) は paid、センシティブな動画は age_restricted、非公開の動画は private、それ以外は classify_error
	- 形式が見つからない失敗を paid にするのはニコニコ動画だけ (YouTube と SoundCloud は classify_error のまま)

	Args:
		message: yt-dlp の例外メッセージ
	Returns:
		ERROR_CODES のいずれか
	Raises:
		なし
	Example:
		classify_niconico_error("ERROR: [niconico] sm1: Sensitive content, login required") -> "age_restricted"
	"""
	if is_paid_restriction(message) or re.search(NO_FORMATS_PATTERN, message.lower()):
		return "paid"
	if re.search(SENSITIVE_PATTERN, message.lower()):
		return "age_restricted"
	if re.search(HIDDEN_PATTERN, message.lower()):
		return "private"
	return classify_error(message)


def is_bot_check(message: str) -> bool:
	"""
	例外メッセージがボット判定か (rate_limited のうち BOT_CHECK_PATTERN に当たるもの)。
	- 単なる回数制限 (HTTP 429、too many requests) は含まない

	Args:
		message: yt-dlp の例外メッセージ
	Returns:
		rate_limited に分類され、ボット判定の文言を含むなら True
	Raises:
		なし
	Example:
		is_bot_check("Sign in to confirm you're not a bot") -> True
	"""
	return classify_error(message) == "rate_limited" and re.search(BOT_CHECK_PATTERN, message.lower()) is not None


# Cookie 関連の失敗の理由の名前 (標準エラーの記録に使う)
COOKIE_FAILURE_JS_CHALLENGE = "js_challenge"
COOKIE_FAILURE_INVALID = "cookies_invalid"
# JS チャレンジ (n / sig) の解読に失敗したときの yt-dlp の警告。Cookie のアカウントに配られたプレイヤーを
# 解読できないと出る (Cookie なしでは別のプレイヤーが配られ、解読できることがある)
JS_CHALLENGE_FAILURE_PATTERN = r"n challenge solving failed|signature solving failed"
# 解読に失敗して音声の形式が残らなかったときの yt-dlp のエラー
FORMAT_UNAVAILABLE_PATTERN = r"requested format is not available"
# Cookie の失効 (ブラウザでの入れ替え) を知らせる yt-dlp の警告
COOKIES_INVALID_PATTERN = r"account cookies are no longer valid"


def cookie_failure(warnings: Sequence[str], message: str) -> str | None:
	"""
	Cookie を使った取得の失敗が、Cookie が原因のものかを判定する。
	- 解読の失敗の警告があり、エラーが形式の不足なら COOKIE_FAILURE_JS_CHALLENGE
	- Cookie の失効の警告があれば COOKIE_FAILURE_INVALID。ただし単なる回数制限 (ボット判定でない rate_limited) は除く
	- Cookie を使っているかは呼び出し側で確かめること

	Args:
		warnings: その取得の間に yt-dlp が出した警告
		message: yt-dlp の例外メッセージ
	Returns:
		Cookie 関連なら理由の名前、違えば None
	Raises:
		なし
	Example:
		cookie_failure(["n challenge solving failed"], "Requested format is not available") -> "js_challenge"
	"""
	lowered = [warning.lower() for warning in warnings]
	reason = message.lower()
	if re.search(FORMAT_UNAVAILABLE_PATTERN, reason) and any(re.search(JS_CHALLENGE_FAILURE_PATTERN, w) for w in lowered):
		return COOKIE_FAILURE_JS_CHALLENGE
	if any(re.search(COOKIES_INVALID_PATTERN, w) for w in lowered):
		if classify_error(message) == "rate_limited" and not is_bot_check(message):
			return None
		return COOKIE_FAILURE_INVALID
	return None


# ワーカーが受け付ける URL のホスト。完全一致のみ (部分一致は youtube.com.evil.example を通すため使わない)
ALLOWED_HOSTS: frozenset[str] = frozenset(
	("youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com", "youtu.be")
)

# Bandcamp のホストの接尾辞 (アーティストごとのサブドメインを受け付ける)
BANDCAMP_HOST_SUFFIX = ".bandcamp.com"

# Bandcamp で受け付けるパスの接頭辞 (曲とアルバムのみ)
BANDCAMP_PATH_PREFIXES: tuple[str, ...] = ("/track/", "/album/")

# SoundCloud のページのホスト (完全一致)。api-v2 は曲の番号の形だけに使う
SOUNDCLOUD_PAGE_HOSTS: frozenset[str] = frozenset(("soundcloud.com", "www.soundcloud.com", "m.soundcloud.com"))
SOUNDCLOUD_API_HOST = "api-v2.soundcloud.com"

# SoundCloud のユーザー名・曲名・プレイリスト名の 1 区間 (ASCII の英数字、_、-)
SOUNDCLOUD_NAME_PATTERN = r"[A-Za-z0-9_-]+"
# 非公開の曲・プレイリストの共有の鍵 (s-<token>)
SOUNDCLOUD_TOKEN_PATTERN = r"s-[A-Za-z0-9_-]+"

# 曲でもプレイリストでもないページの先頭の区間 (ユーザーの下の同名の区間も、ユーザーのページとして断る)
SOUNDCLOUD_RESERVED_SEGMENTS: frozenset[str] = frozenset((
	"sets", "tracks", "albums", "reposts", "likes", "spotlight", "comments", "stations", "discover", "you", "upload", "search",
))

SOUNDCLOUD_TRACK_PATH = re.compile(rf"/({SOUNDCLOUD_NAME_PATTERN})/({SOUNDCLOUD_NAME_PATTERN})(?:/{SOUNDCLOUD_TOKEN_PATTERN})?")
SOUNDCLOUD_SET_PATH = re.compile(rf"/({SOUNDCLOUD_NAME_PATTERN})/sets/{SOUNDCLOUD_NAME_PATTERN}(?:/{SOUNDCLOUD_TOKEN_PATTERN})?")
SOUNDCLOUD_API_TRACK_PATH = re.compile(r"/tracks/[0-9]+")
SOUNDCLOUD_API_QUERY = re.compile(rf"secret_token={SOUNDCLOUD_TOKEN_PATTERN}")

# ログと失敗の文言で限定公開の鍵を伏せる規則と、伏せた後の形 (Rust の log_label の s-*** に合わせる)
SOUNDCLOUD_MASK = "***"
SOUNDCLOUD_TOKEN_IN_TEXT = re.compile(rf"/{SOUNDCLOUD_TOKEN_PATTERN}")
SOUNDCLOUD_SECRET_QUERY_IN_TEXT = re.compile(r"secret_token=[^&\s]+")

# ニコニコ動画のページのホスト (完全一致)。ボットが送るのは正規化した形だけ
NICONICO_HOST = "www.nicovideo.jp"
# 動画 (sm・so・nm + 数字) とマイリスト (数字) の正規化した形のパス
NICONICO_VIDEO_PATH = re.compile(r"/watch/(?:sm|so|nm)[0-9]+")
NICONICO_MYLIST_PATH = re.compile(r"/mylist/[0-9]+")

# 受け付ける URL のスキーム
ALLOWED_SCHEMES: frozenset[str] = frozenset(("http", "https"))


class UnsupportedUrlError(ValueError):
	"""YouTube 以外の URL など、ワーカーが受け付けない URL。応答では unsupported_url になる"""


def validate_url(url: object) -> str:
	"""
	URL が YouTube、Bandcamp の曲・アルバム、SoundCloud の曲・プレイリスト、ニコニコ動画の動画・マイリストのものか検査する。SSRF の防止が目的 (URL は利用者の入力で、ワーカーは Cookie を持つ)。

	Args:
		url: 要求に入っていた URL
	Returns:
		検査を通った URL (そのまま)
	Raises:
		UnsupportedUrlError: 文字列でない、スキームが http / https でない、
			ユーザー情報やポートを含む、ホストが ALLOWED_HOSTS に完全一致せず、Bandcamp の曲・アルバム、SoundCloud の曲・プレイリスト、ニコニコ動画の正規化した動画・マイリストのいずれでもない場合
	Example:
		validate_url("https://youtu.be/abc") -> "https://youtu.be/abc"
	"""
	if not isinstance(url, str) or not url or any(c.isspace() or ord(c) < 0x20 for c in url):
		raise UnsupportedUrlError("unsupported url")
	try:
		parsed = urlparse(url)
		host = parsed.hostname
		port = parsed.port
	except ValueError as error:
		raise UnsupportedUrlError("unsupported url") from error
	if parsed.scheme.lower() not in ALLOWED_SCHEMES or parsed.username is not None or parsed.password is not None:
		raise UnsupportedUrlError("unsupported url")
	if port is not None or host is None:
		raise UnsupportedUrlError("unsupported url")
	if host in ALLOWED_HOSTS or is_bandcamp_page(host, parsed.path) or is_soundcloud_url(host, parsed.path, parsed.query):
		return url
	if not parsed.query and is_niconico_url(host, parsed.path):
		return url
	raise UnsupportedUrlError("unsupported url")


def is_bandcamp_page(host: str, path: str) -> bool:
	"""
	Bandcamp の曲またはアルバムのページか判定する。
	- ホストが <サブドメイン>.bandcamp.com で、パスが /track/ か /album/ で始まるときだけ真
	- bandcamp.com 自体と、末尾が一致するだけの別ドメイン (evilbandcamp.com) は偽

	Args:
		host: URL のホスト (urlparse の hostname。小文字)
		path: URL のパス
	Returns:
		Bandcamp の曲かアルバムのページなら True
	Raises:
		なし
	Example:
		is_bandcamp_page("artist.bandcamp.com", "/track/song") -> True
	"""
	if not host.endswith(BANDCAMP_HOST_SUFFIX) or host == BANDCAMP_HOST_SUFFIX.lstrip("."):
		return False
	return path.startswith(BANDCAMP_PATH_PREFIXES)


def is_soundcloud_url(host: str, path: str, query: str) -> bool:
	"""
	SoundCloud の曲またはプレイリストの URL か判定する。
	- ページ (soundcloud.com、www.、m.): /<user>/<track>、/<user>/<track>/s-<token>、/<user>/sets/<name>(/s-<token>)。
		問い合わせは付けない。先頭の区間と、曲の位置の区間が SOUNDCLOUD_RESERVED_SEGMENTS の語なら曲ではない
	- api-v2.soundcloud.com: /tracks/<数字> に、任意で secret_token=s-<token> だけの問い合わせ
	- 短縮のホスト (on.soundcloud.com) と、末尾が一致するだけの別ドメインは偽

	Args:
		host: URL のホスト (urlparse の hostname。小文字)
		path: URL のパス
		query: URL の問い合わせ (? の後ろ)
	Returns:
		SoundCloud の曲かプレイリストの URL なら True
	Raises:
		なし
	Example:
		is_soundcloud_url("soundcloud.com", "/forss/flickermood", "") -> True
	"""
	if host == SOUNDCLOUD_API_HOST:
		return SOUNDCLOUD_API_TRACK_PATH.fullmatch(path) is not None and (not query or SOUNDCLOUD_API_QUERY.fullmatch(query) is not None)
	if host not in SOUNDCLOUD_PAGE_HOSTS or query:
		return False
	if SOUNDCLOUD_SET_PATH.fullmatch(path):
		return path.split("/")[1] not in SOUNDCLOUD_RESERVED_SEGMENTS
	matched = SOUNDCLOUD_TRACK_PATH.fullmatch(path)
	if matched is None:
		return False
	return not any(segment in SOUNDCLOUD_RESERVED_SEGMENTS for segment in matched.groups())


def mask_soundcloud_text(text: str) -> str:
	"""
	文言の中の SoundCloud の限定公開の鍵を伏せる。
	- パスの区間 /s-<token> は /s-***、問い合わせの secret_token=<値> は secret_token=*** にする
	- s- で始まる利用者名などの区間も伏せる (伏せすぎは許す)

	Args:
		text: yt-dlp の失敗の文言、ログの行、URL など
	Returns:
		伏せた文言
	Raises:
		なし
	Example:
		mask_soundcloud_text("[soundcloud:set] a/sets/b/s-AbC: HTTP Error 404") -> "[soundcloud:set] a/sets/b/s-***: HTTP Error 404"
	"""
	masked = SOUNDCLOUD_TOKEN_IN_TEXT.sub(f"/s-{SOUNDCLOUD_MASK}", text)
	return SOUNDCLOUD_SECRET_QUERY_IN_TEXT.sub(f"secret_token={SOUNDCLOUD_MASK}", masked)


def soundcloud_log_label(url: str) -> str:
	"""
	SoundCloud の URL をログに出す形にする。問い合わせと断片を落とし、パスの /s-<token> を伏せる。

	Args:
		url: SoundCloud の曲・プレイリストの URL
	Returns:
		ログに出す文字列
	Raises:
		なし
	Example:
		soundcloud_log_label("https://soundcloud.com/a/sets/b/s-AbC") -> "https://soundcloud.com/a/sets/b/s-***"
	"""
	parsed = urlparse(url)
	return mask_soundcloud_text(parsed._replace(query="", fragment="").geturl())


def is_niconico_url(host: str, path: str) -> bool:
	"""
	ニコニコ動画の動画またはマイリストの、正規化した URL か判定する。
	- ホストは www.nicovideo.jp。パスは /watch/(sm|so|nm)<数字> か /mylist/<数字> だけ

	Args:
		host: URL のホスト (urlparse の hostname。小文字)
		path: URL のパス
	Returns:
		ニコニコ動画の動画かマイリストなら True
	Raises:
		なし
	Example:
		is_niconico_url("www.nicovideo.jp", "/watch/sm9") -> True
	"""
	if host != NICONICO_HOST:
		return False
	return NICONICO_VIDEO_PATH.fullmatch(path) is not None or NICONICO_MYLIST_PATH.fullmatch(path) is not None
