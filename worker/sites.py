"""
YouTube 以外のサイト (SoundCloud、ニコニコ動画) の解決と一覧に共通の部品。
- サイトごとの YoutubeDL を形式ごとに持つ入れ物 (SiteInstances)
- サイトの取得の失敗の型 (SiteFailedError と、その SoundCloud・ニコニコ動画の版) と、失敗を分類して送出する関数
- 解決の結果が 1 曲かの確かめ (ensure_single_item)
- yt-dlp を import しない (YoutubeDL の型は呼び出し側が渡す)。worker から読み込む

呼び出し例:
	site = SiteInstances(yt_dlp.YoutubeDL, base_options, "bestaudio", {"extract_flat": "in_playlist"})
	info = site.stream(None).extract_info(url, download=False)
	ensure_single_item(info)
"""
from typing import Any, Callable, NoReturn

from protocol import classify_error, classify_niconico_error, is_drm_protected, mask_soundcloud_text

# 解決 (resolve) に再生リストの URL が渡されたときの失敗の文言
PLAYLIST_IN_RESOLVE_MESSAGE = "resolve に再生リストの URL が渡されました"


class SiteInstances:
	"""
	1 つのサイトの YoutubeDL を、解決用は形式ごとに、一覧用は 1 つ持つ。どれも最初の要求で作る。
	- メインスレッドだけが使う (スレッド間で共有しない)
	- 一覧用は list_options (要素を処理させない設定など) を足して作る

	Attributes:
		base: インスタンスの生成に使うオプション
	Example:
		site = SiteInstances(yt_dlp.YoutubeDL, {"quiet": True}, "bestaudio", {"extract_flat": "in_playlist"})
		site.stream("hls_aac_160k").extract_info(url, download=False)
	"""

	def __init__(
		self, factory: Callable[[dict[str, Any]], Any], base: dict[str, Any], default_format: str,
		list_options: dict[str, Any],
	) -> None:
		"""
		Args:
			factory: オプションから YoutubeDL を作る関数 (yt_dlp.YoutubeDL)
			base: インスタンスの生成に使うオプション (format と一覧の設定は含めない)
			default_format: 形式を固定しないときの format
			list_options: 一覧用のインスタンスだけに足すオプション (extract_flat など)
		Example:
			SiteInstances(yt_dlp.YoutubeDL, base, SOUNDCLOUD_FORMAT, LIST_OPTIONS)
		"""
		self._factory = factory
		self.base = base
		self._default_format = default_format
		self._list_options = list_options
		self._streams: dict[str | None, Any] = {}
		self._lister: Any | None = None

	def stream(self, format_id: str | None) -> Any:
		"""
		解決用のインスタンスを返す。無ければ作る。

		Args:
			format_id: 固定する形式。None (または空) なら既定の形式
		Returns:
			YoutubeDL のインスタンス (形式ごとに 1 つ)
		Example:
			site.stream(None).extract_info(url, download=False)
		"""
		key = format_id or None
		if key not in self._streams:
			self._streams[key] = self._factory({**self.base, "format": key or self._default_format})
		return self._streams[key]

	def lister(self) -> Any:
		"""
		一覧用のインスタンスを返す。無ければ作る。

		Returns:
			YoutubeDL のインスタンス
		Example:
			site.lister().extract_info(url, download=False, process=False)
		"""
		if self._lister is None:
			self._lister = self._factory({**self.base, **self._list_options})
		return self._lister

	def instances(self) -> list[Any]:
		"""
		作ったインスタンスをすべて返す (接続の張り直しに使う)。

		Returns:
			解決用 (形式ごと) と一覧用のインスタンスの一覧。まだ作っていなければ空
		Example:
			reset_connections(site.instances())
		"""
		lister = [] if self._lister is None else [self._lister]
		return [*self._streams.values(), *lister]


def ensure_single_item(info: dict[str, Any]) -> None:
	"""
	解決の結果が 1 曲かを確かめる。再生リストの結果 (entries があり url が無い) なら失敗にする。

	Args:
		info: yt-dlp の情報の辞書
	Returns:
		なし
	Raises:
		ValueError: 結果が再生リストで url を持たない場合
	Example:
		ensure_single_item({"url": "https://x.invalid/a"})
	"""
	if info.get("entries") is not None and not info.get("url"):
		raise ValueError(PLAYLIST_IN_RESOLVE_MESSAGE)


class SiteFailedError(Exception):
	"""
	YouTube 以外のサイトの解決・一覧の取得の失敗。応答では code のエラーコードになる。
	- 予備設定での取り直しは使わない (サイトごとの分類を済ませてから送出する)

	呼び出し例:
		raise SiteFailedError("HTTP Error 404", "not_found")
	"""

	def __init__(self, message: str, code: str) -> None:
		"""
		Args:
			message: 失敗の文言
			code: ERROR_CODES のいずれか
		Example:
			SiteFailedError("HTTP Error 404", "not_found")
		"""
		super().__init__(message)
		self.code = code


class SoundCloudFailedError(SiteFailedError):
	"""
	SoundCloud の解決・一覧の取得の失敗。
	- 文言は限定公開の鍵 (/s-<token>、secret_token=) を伏せたもの
	- DRM 保護は drm にする。YouTube の DRM の動画には使わない (internal のまま予備設定で取り直す)

	呼び出し例:
		raise SoundCloudFailedError("ERROR: [soundcloud:set] a/sets/b/s-***: HTTP Error 404", "not_found")
	"""


class NiconicoFailedError(SiteFailedError):
	"""
	ニコニコ動画の解決・一覧の取得の失敗。
	- 有料・会員限定は paid、センシティブな動画は age_restricted にする (YouTube には使わない)

	呼び出し例:
		raise NiconicoFailedError("ERROR: [niconico] sm9: Premium members only", "paid")
	"""


class PreviewOnlyError(Exception):
	"""選ばれた形式が試聴 (preview) だけの曲。応答では preview になる"""


def raise_soundcloud_failure(error: Exception) -> NoReturn:
	"""
	SoundCloud の取得の失敗を、分類と鍵の伏せを済ませた SoundCloudFailedError にして送出する。
	- DRM 保護の文言なら drm、それ以外は classify_error の分類

	Args:
		error: yt-dlp の extract_info などが送出した例外
	Returns:
		なし (必ず送出する)
	Raises:
		SoundCloudFailedError: 常に
	Example:
		try:
			info = instance.extract_info(url, download=False)
		except Exception as error:
			raise_soundcloud_failure(error)
	"""
	message = str(error)
	code = "drm" if is_drm_protected(message) else classify_error(message)
	raise SoundCloudFailedError(mask_soundcloud_text(message), code) from error


def raise_niconico_failure(error: Exception) -> NoReturn:
	"""
	ニコニコ動画の取得の失敗を、分類を済ませた NiconicoFailedError にして送出する。

	Args:
		error: yt-dlp の extract_info などが送出した例外
	Returns:
		なし (必ず送出する)
	Raises:
		NiconicoFailedError: 常に
	Example:
		try:
			info = instance.extract_info(url, download=False)
		except Exception as error:
			raise_niconico_failure(error)
	"""
	message = str(error)
	raise NiconicoFailedError(message, classify_niconico_error(message)) from error
