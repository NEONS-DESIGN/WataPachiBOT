"""
URL の判定と読み取り。
- 動画の URL から動画 ID を、ミックスの URL から再生リスト ID を取り出す
- 検査済みの URL がどのサイトのものかを判定する (受け付けるかの検査は protocol.validate_url)
- 再生用の URL から期限を読む
- 通信せず、yt-dlp にも依存しない。worker と results から読み込む

呼び出し例:
	if is_soundcloud_target(url): ...
	video_id = video_id_from_url("https://youtu.be/jNQXAC9IVRw")
"""
import re
import urllib.parse
from typing import Any

from protocol import ALLOWED_HOSTS, is_niconico_url, is_soundcloud_url

# YouTube の動画 ID の形 (11 文字)。予備設定へ直接回す動画を URL から見分けるのに使う
VIDEO_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{11}")
# パスの 2 番目が動画 ID になる YouTube のパスの接頭辞 (/shorts/<ID> など)
VIDEO_ID_PATH_PREFIXES = ("shorts", "live", "embed", "v", "e")
# 動画 ID をパスの先頭に持つ短縮 URL のホスト
SHORT_URL_HOSTS = ("youtu.be",)

# ミックス (YouTube Music のラジオなど、自動生成の再生リスト) の再生リスト ID の接頭辞
# 動画 ID の無い URL (playlist?list=RD...) は YouTube が "This playlist type is unviewable" で拒むため、
# 先頭の曲の動画 ID を付けた watch の URL に直してから一覧を取る (yt-dlp は watch ページからならミックスを取れる)
MIX_PLAYLIST_PREFIX = "RD"
# /next の応答で、ミックスの曲の一覧がある場所
MIX_CONTENTS_PATH = ("contents", "twoColumnWatchNextResults", "playlist", "playlist", "contents")
# 曲の一覧の各要素で、動画を表す部品の名前と、その中の動画 ID のキー
MIX_VIDEO_RENDERER = "playlistPanelVideoRenderer"
MIX_VIDEO_ID_KEY = "videoId"

# Bandcamp の再生用 URL のホストの接尾辞と、期限 (unix 秒) を持つ問い合わせの鍵
BANDCAMP_STREAM_HOST_SUFFIX = "bcbits.com"
BANDCAMP_EXPIRY_PATTERN = re.compile(r"[?&]ts=(\d+)")


def video_id_from_url(url: str) -> str | None:
	"""
	動画の URL から動画 ID を取り出す。予備設定へ直接回す動画を見分けるのに使う。
	- watch?v=<ID>、youtu.be/<ID>、/shorts/<ID> などの形に対応する。ホストの検査は validate_url で済ませておくこと
	- ID の形 (VIDEO_ID_PATTERN) に合わなければ None (見分けられない URL は通常の経路で解決する)

	Args:
		url: 検査済みの動画の URL
	Returns:
		11 文字の動画 ID。取り出せなければ None
	Raises:
		なし
	Example:
		video_id_from_url("https://www.youtube.com/watch?v=jNQXAC9IVRw") -> "jNQXAC9IVRw"
		video_id_from_url("https://youtu.be/jNQXAC9IVRw?t=1") -> "jNQXAC9IVRw"
	"""
	try:
		parsed = urllib.parse.urlsplit(url)
		host = (parsed.hostname or "").lower()
	except ValueError:
		return None
	segments = [segment for segment in parsed.path.split("/") if segment]
	if host in SHORT_URL_HOSTS:
		candidate = segments[0] if segments else None
	elif segments[:1] == ["watch"]:
		candidate = next(iter(urllib.parse.parse_qs(parsed.query).get("v", [])), None)
	elif len(segments) >= 2 and segments[0] in VIDEO_ID_PATH_PREFIXES:
		candidate = segments[1]
	else:
		candidate = None
	if candidate is None or not VIDEO_ID_PATTERN.fullmatch(candidate):
		return None
	return candidate


def mix_playlist_id(url: str) -> str | None:
	"""
	動画 ID の無いミックスの URL なら、その再生リスト ID を返す。
	- list の値が MIX_PLAYLIST_PREFIX で始まり、v が無い URL だけが対象 (v があれば yt-dlp がそのまま取れる)
	- ホストの検査は validate_url で済ませておくこと

	Args:
		url: 検査済みの再生リストの URL
	Returns:
		ミックスの再生リスト ID。対象外なら None
	Raises:
		なし
	Example:
		mix_playlist_id("https://music.youtube.com/playlist?list=RDabc") -> "RDabc"
		mix_playlist_id("https://www.youtube.com/playlist?list=PLabc") -> None
	"""
	try:
		params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
	except ValueError:
		return None
	if params.get("v"):
		return None
	playlist_id = next(iter(params.get("list", [])), "")
	return playlist_id if playlist_id.startswith(MIX_PLAYLIST_PREFIX) else None


def first_mix_video_id(response: Any) -> str | None:
	"""
	/next API の応答から、ミックスの先頭の曲の動画 ID を取り出す。
	- 曲の一覧 (MIX_CONTENTS_PATH) の中で、最初の MIX_VIDEO_RENDERER の動画 ID を返す (他の部品は飛ばす)
	- 応答の形が想定と違う、または動画 ID の形 (VIDEO_ID_PATTERN) でなければ None (URL に入れないため)

	Args:
		response: /next API の応答 (JSON を読んだもの)
	Returns:
		11 文字の動画 ID。取り出せなければ None
	Raises:
		なし
	Example:
		first_mix_video_id(worker.flat.get_info_extractor("YoutubeTab")._extract_response(...)) -> "TPbZ3IQZ-68"
	"""
	node: Any = response
	for key in MIX_CONTENTS_PATH:
		if not isinstance(node, dict):
			return None
		node = node.get(key)
	if not isinstance(node, list):
		return None
	for item in node:
		renderer = item.get(MIX_VIDEO_RENDERER) if isinstance(item, dict) else None
		if not isinstance(renderer, dict):
			continue
		video_id = renderer.get(MIX_VIDEO_ID_KEY)
		return video_id if isinstance(video_id, str) and VIDEO_ID_PATTERN.fullmatch(video_id) else None
	return None


def bandcamp_expiry(stream_url: object) -> int | None:
	"""
	Bandcamp の再生用 URL (bcbits.com) の ts= を期限 (unix 秒) として読む。
	- ホストが bcbits.com かそのサブドメインのときだけ読む。ほかのホストの ts= は期限にしない

	Args:
		stream_url: yt-dlp が返した再生用の URL
	Returns:
		期限の unix 秒。読めなければ None
	Raises:
		なし
	Example:
		bandcamp_expiry("https://t4.bcbits.com/stream/x?ts=1796035927&t=a") -> 1796035927
	"""
	if not isinstance(stream_url, str):
		return None
	try:
		host = urllib.parse.urlparse(stream_url).hostname or ""
	except ValueError:
		return None
	if host != BANDCAMP_STREAM_HOST_SUFFIX and not host.endswith("." + BANDCAMP_STREAM_HOST_SUFFIX):
		return None
	match = BANDCAMP_EXPIRY_PATTERN.search(stream_url)
	return int(match.group(1)) if match else None


def is_soundcloud_target(url: str) -> bool:
	"""
	検査済みの URL が SoundCloud のものか返す。

	Args:
		url: validate_url を通った URL
	Returns:
		SoundCloud の曲・プレイリストの URL なら True
	Example:
		is_soundcloud_target("https://soundcloud.com/forss/flickermood") -> True
	"""
	parsed = urllib.parse.urlparse(url)
	return parsed.hostname is not None and is_soundcloud_url(parsed.hostname, parsed.path, parsed.query)


def is_niconico_target(url: str) -> bool:
	"""
	検査済みの URL がニコニコ動画のものか返す。

	Args:
		url: validate_url を通した URL
	Returns:
		ニコニコ動画の動画・マイリストの URL なら True
	Raises:
		なし
	Example:
		is_niconico_target("https://www.nicovideo.jp/watch/sm9") -> True
	"""
	parsed = urllib.parse.urlparse(url)
	return parsed.hostname is not None and is_niconico_url(parsed.hostname, parsed.path)


def is_youtube_target(url: str) -> bool:
	"""
	検査済みの URL が YouTube のもの (ホストが ALLOWED_HOSTS) か返す。パスの形は見ない。

	Args:
		url: validate_url を通った URL
	Returns:
		YouTube の URL なら True。Bandcamp・SoundCloud と、解釈できない URL は False
	Raises:
		なし
	Example:
		is_youtube_target("https://youtu.be/jNQXAC9IVRw") -> True
	"""
	try:
		host = urllib.parse.urlsplit(url).hostname
	except ValueError:
		return False
	return host is not None and host in ALLOWED_HOSTS


def expiry_from_url(stream_url: object) -> int | None:
	"""
	再生用 URL から期限 (unix 秒) を取り出す。YouTube の expire、無ければ Bandcamp の ts。

	Args:
		stream_url: 再生用の URL (文字列以外や None は期限なし)
	Returns:
		期限、取り出せなければ None
	Example:
		expiry_from_url("https://x.invalid/a?expire=99") -> 99
	"""
	match = re.search(r"[?&/]expire[=/](\d+)", stream_url if isinstance(stream_url, str) else "")
	return int(match.group(1)) if match else bandcamp_expiry(stream_url)
