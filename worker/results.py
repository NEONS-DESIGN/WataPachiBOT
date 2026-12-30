"""
yt-dlp の 1 曲の情報から、resolve の応答の result を組み立てる部品。
- 巨大な情報 (formats など) を除き、期限・使えるようになる時刻・ニコニコ動画の Cookie とサムネイルを選ぶ
- 通信せず、yt-dlp にも依存しない。worker から読み込む

呼び出し例:
	result = stream_result(info, used_fallback=False)
"""
from typing import Any

from urls import expiry_from_url

# 応答の hls_cookie に残す Cookie の名前。一覧と鍵の取得に要るのはこれだけで、他のログインの Cookie は渡さない
NICONICO_HLS_COOKIE_NAME = "domand_bid"
# ニコニコ動画のサムネイルとして選ぶ候補の id (yt-dlp の thumbnails の id)。前ほど優先する。
# - ogp は使わない。投稿者が大きい画像を用意していない動画では、再生マークを焼き込んだ画像になる
# - player は 960x540 で再生マークが無い。largeUrl 以降は小さく、古い動画には無いことがある
NICONICO_THUMBNAIL_IDS = ("player", "largeUrl", "middleUrl", "url")
# HLS の protocol 名。期限と大きさは Rust 側が一覧から決めるため、応答では None にする
HLS_PROTOCOLS = ("m3u8", "m3u8_native")

# 応答に含める項目 (formats などの巨大なデータは返さない)
RESOLVE_KEYS = (
	"id", "title", "duration", "thumbnail", "webpage_url", "url", "http_headers",
	"ext", "acodec", "protocol", "format_id", "abr",
)


def selected_available_at(info: dict[str, Any]) -> int | None:
	"""
	選ばれた形式の available_at (URL が使えるようになる UNIX 秒) を返す。
	- requested_formats があれば、その音声の形式 (vcodec が none、無ければ先頭) を見る。無ければ info 本体を見る

	Args:
		info: yt-dlp の情報の辞書
	Returns:
		UNIX 秒の整数。無い、または数値でなければ None
	Example:
		selected_available_at({"available_at": 1793000123}) -> 1793000123
	"""
	source = info
	requested = info.get("requested_formats")
	if requested:
		audio = [f for f in requested if isinstance(f, dict) and f.get("vcodec") in (None, "none")]
		candidates = audio or [f for f in requested if isinstance(f, dict)]
		if candidates:
			source = candidates[0]
	value = source.get("available_at")
	if isinstance(value, bool) or not isinstance(value, (int, float)):
		return None
	return int(value)


def stream_result(info: dict[str, Any], used_fallback: bool, length_from_list: bool = False) -> dict[str, Any]:
	"""
	yt-dlp の 1 曲の情報から resolve の応答の result を組み立てる。
	- 概算 (filesize_approx) は使わない。Rust 側が byte 単位で Range を取るため、正確な値だけ返す。
		正確な値が無ければ None を返し、Rust 側が Range 要求で全長を得る
	- length_from_list が True で、プロトコルが HLS (HLS_PROTOCOLS) なら filesize と expires_at を None にする
		(Rust 側が一覧から決める)

	Args:
		info: yt-dlp の情報の辞書 (1 曲)
		used_fallback: 予備設定 (Cookie なしを含む) で取得したか。応答の fallback になる
		length_from_list: HLS の長さと期限を一覧に任せるか (SoundCloud)
	Returns:
		RESOLVE_KEYS と filesize、expires_at、is_live、available_at、fallback、hls_cookie (常に None) を含む辞書
	Raises:
		なし
	Example:
		stream_result({"url": "https://x.invalid/a?expire=99", "protocol": "https"}, False)["expires_at"] -> 99
	"""
	result = {key: info.get(key) for key in RESOLVE_KEYS}
	if length_from_list and info.get("protocol") in HLS_PROTOCOLS:
		result["filesize"] = None
		result["expires_at"] = None
	else:
		result["filesize"] = info.get("filesize") or None
		result["expires_at"] = expiry_from_url(info.get("url"))
	result["is_live"] = bool(info.get("is_live"))
	result["available_at"] = selected_available_at(info)
	result["fallback"] = used_fallback
	result["hls_cookie"] = None
	return result


def niconico_hls_cookie(cookies: object) -> str | None:
	"""
	ニコニコ動画の形式の cookies (Set-Cookie 風の 1 つの文字列) から、domand_bid だけを取り出す。
	- ほかの Cookie (ログインの user_session など) と属性 (Domain、Path、Expires) は捨てる

	Args:
		cookies: yt-dlp の形式の cookies の値
	Returns:
		"domand_bid=<値>"。文字列でない、または domand_bid が無ければ None
	Raises:
		なし
	Example:
		niconico_hls_cookie("nicosid=a; Path=/; domand_bid=b; Expires=1") -> "domand_bid=b"
	"""
	if not isinstance(cookies, str):
		return None
	prefix = f"{NICONICO_HLS_COOKIE_NAME}="
	for part in cookies.split(";"):
		part = part.strip()
		if part.startswith(prefix) and len(part) > len(prefix):
			return part
	return None


def niconico_thumbnail(info: dict[str, Any]) -> Any:
	"""
	ニコニコ動画の解決結果から、カードに出すサムネイルの URL を選ぶ。
	- thumbnails のうち id が NICONICO_THUMBNAIL_IDS にあり、url が文字列のものを、その並びの順に探す
	- 1 つも無ければ yt-dlp が選んだ thumbnail (ogp) をそのまま返す

	Args:
		info: yt-dlp の情報の辞書 (ニコニコ動画の 1 本)
	Returns:
		サムネイルの URL。候補が無ければ info の thumbnail (None や文字列以外もありうる)
	Raises:
		なし
	Example:
		niconico_thumbnail({"thumbnails": [{"id": "player", "url": "https://a.invalid/p"}]}) -> "https://a.invalid/p"
	"""
	thumbnails = info.get("thumbnails")
	if isinstance(thumbnails, list):
		by_id = {
			item.get("id"): item.get("url")
			for item in thumbnails
			if isinstance(item, dict) and isinstance(item.get("url"), str) and item.get("url")
		}
		for thumbnail_id in NICONICO_THUMBNAIL_IDS:
			if thumbnail_id in by_id:
				return by_id[thumbnail_id]
	return info.get("thumbnail")
