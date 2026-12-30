"""
yt-dlp の高速化。yt-dlp の内部 API に依存するため、どれが失敗しても標準の動作のまま続ける。
- apply: プロセス全体の差し替え (プレイヤーキャッシュ、Premium 判定の固定、プレイヤーの URL の補い、STS の記憶、
	常駐 Deno の登録)。YoutubeDL の生成より前に呼ぶ
- forget_player_url: 覚えたプレイヤーの URL を捨てる (版が原因かもしれない解決の失敗の後に呼ぶ)
- refresh_player_url: 期限切れのまま使ったプレイヤーの URL を取り直す (応答の後と温めで、専用のスレッドから呼ぶ)。
	版が替わっていれば、STS と常駐 Deno の準備を済ませてから覚える
- promote_prepared_player: 準備しておいた常駐 Deno へ切り替える (応答の後に呼ぶ)
- current_player_url: 今の解決で使うプレイヤーの URL を返す (起動時の準備で使う)
- stream_options: 解決用の YoutubeDL に足すオプション (Cookie があるときだけ web_music と player_skip)
- fallback_options: 解決の失敗後に 1 回だけ使う予備設定 (extractor_args を外し、Chrome の TLS 偽装を付ける)
- warm_up: 起動時の準備 (Cookie の読み込み、接続の確立、古いプレイヤーキャッシュの掃除、常駐 Deno の準備、STS の準備)
- shutdown: 常駐 Deno を止める
- 各機能は独立に試し、例外は標準エラーへ記録して False を返す。標準出力には何も書かない

出典: NEONS-DESIGN/SatouSioBOT のコミット ed502a6 の module/extractor.py と module/options.py を移植した
MIT License, Copyright (c) 2026 NEONS-DESIGN

呼び出し例:
	config = SpeedupConfig(cookies="firefox", premium="auto")
	applied = apply(config)
	stream = YoutubeDL({**options, **stream_options(config, applied)})
	applied.update(warm_up(stream, flat, config, applied, searcher))
"""
import re
import shutil
import sys
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterable

# プレイヤーキャッシュの補助は resident_jsc と共有するため別のモジュールに置く。従来の名前でも参照できるようにする
from player_cache import PLAYER_CACHE_KEY_PREFIX, player_cache_files  # noqa: F401

# --premium の値。auto は yt-dlp の自動判定 (初期データの取得が要る) に任せる
PREMIUM_AUTO = "auto"
PREMIUM_YES = "yes"
PREMIUM_NO = "no"

# 常駐 Deno に使う実行ファイルの名前。yt-dlp の標準の Deno プロバイダと同じく PATH から探す
DENO_COMMAND = "deno"

# 前処理済みプレイヤーのキャッシュを残す版数 (1 版あたり約 4MB。YouTube がプレイヤーを更新するたびに増える。出典の固定値)
PLAYER_CACHE_KEEP = 2

# Cookie があるときの解決用の yt-dlp の設定 (ログイン Cookie が前提。webpage と configs の取得を省く。出典の固定値)
COOKIE_PLAYER_CLIENTS = ("web_music",)
COOKIE_PLAYER_SKIP = ("webpage", "configs")
# Premium の判定を固定したときに省く初期データ (/next API) を表す player_skip の値
SKIP_INITIAL_DATA = "initial_data"

# プレイヤーの URL (iframe_api から読む版) を覚えておく秒数。解決のたびの iframe_api の取得 (開発機で 70〜100ms) を省く
# (YouTube がプレイヤーを替えても、前の版は長く使えるため、短い間の古さは問題にならない)
# - 過ぎた URL もすぐには捨てず、その要求ではそのまま使い、応答の後 (refresh_player_url) に取り直す
PLAYER_URL_TTL_SECONDS = 600.0
# 期限を過ぎた URL をそのまま使ってよい上限の秒数 (覚えた時点から)。これを過ぎたら捨て、その要求の中で取り直す
# (応答の後の取り直しは要求が来てから行うため、長く使われなかったワーカーでは URL が古いまま残る。
#  前の版は長く使えるが、古すぎる版で失敗して予備設定に回るのを避ける)
PLAYER_URL_STALE_LIMIT_SECONDS = 24 * 60 * 60.0
# iframe_api から読んだプレイヤーの URL の記憶の鍵 (版は設定によらないため 1 つだけ覚える)
IFRAME_PLAYER_KEY = ("iframe_api",)
# 今のプレイヤーの版を読む URL と、版 (16 進 8 桁) を取り出す正規表現 (yt-dlp が 2026-12 まで使っていたものと同じ)
IFRAME_API_URL = "https://www.youtube.com/iframe_api"
IFRAME_PLAYER_ID_PATTERN = re.compile(r"player\\?/([0-9a-fA-F]{8})\\?/")
# iframe_api の版から作るプレイヤーの URL の道筋 (web の ytcfg の PLAYER_JS_URL と同じ形)。
# クライアントごとの種類 (tv、tcl など) への置き換えは yt-dlp の _extract_player_url に任せる
IFRAME_PLAYER_PATH = "player_ias.vflset/en_US/base.js"
# yt-dlp の ytcfg でプレイヤーの URL を持つ鍵
YTCFG_PLAYER_URL_KEY = "PLAYER_JS_URL"
# yt-dlp の YouTube の extractor の名前 (get_info_extractor の鍵)
YOUTUBE_IE_KEY = "Youtube"

# 署名の時刻 (STS) の yt-dlp の記憶の名前 (_load_player_data_from_cache の name)
STS_DATA_NAME = "sts"
# STS をディスクに覚える yt-dlp のキャッシュの区分 (yt-dlp 自身の youtube-sts とは分ける)
# - STS はプレイヤーの版と種類 (鍵) で決まり、変わらない。yt-dlp は extractor のインスタンスの中にしか覚えないため、
#   ワーカーの起動の後の最初の解決でプレイヤーの JS 全体を取り直していた
STS_CACHE_SECTION = "watapachi-sts"

# 予備設定の TLS 偽装の対象 (出典の固定値)
FALLBACK_IMPERSONATE = "chrome"

# 起動時に接続を確立しておく軽い URL。一覧用は www、解決用は Cookie があれば web_music の API も使う (出典の固定値)
WARMUP_URL = "https://www.youtube.com/generate_204"
WARMUP_MUSIC_URL = "https://music.youtube.com/generate_204"
# 接続の確立を待つ上限秒数。起動を待たせすぎないよう socket_timeout より短くする
WARMUP_TIMEOUT_SECONDS = 3
# 常駐 Deno の準備 (起動、スクリプトの評価、プレイヤーの読み込み) を待つ上限秒数
# 準備の間は標準入力を読まず、Rust 側は起動の ping への応答を worker.startup_timeout_secs (設定例では 60 秒) まで待つ。
# Cookie の読み込みと接続の確立も同じ待ちに入るため、その上限より十分短くする
RESIDENT_WARMUP_TIMEOUT_SECONDS = 10

# 常駐 Deno のモジュールの名前。登録できたときだけ sys.modules にある
RESIDENT_JSC_MODULE = "resident_jsc"

# 標準エラーへ出す記録の接頭辞
LOG_PREFIX = "[speedups]"


@dataclass(frozen=True)
class SpeedupConfig:
	"""
	高速化の設定。Rust 側が config から作る CLI 引数をそのまま入れる。

	Attributes:
		cookies: Cookie を読むブラウザの名前 ("firefox" など)。使わないなら None
		premium: "yes" / "no" / "auto"
	Example:
		SpeedupConfig(cookies="firefox", premium="auto")
	"""

	cookies: str | None
	premium: str


def log(message: str) -> None:
	"""
	高速化の記録を標準エラーへ 1 行出す。

	Args:
		message: 本文
	Returns:
		なし
	Raises:
		なし
	Example:
		log("player_cache: 失敗")
	"""
	print(f"{LOG_PREFIX} {message}", file=sys.stderr, flush=True)


def _attempt(name: str, action: Callable[[], bool]) -> bool:
	"""
	1 つの高速化を試し、成否を返す。例外は記録して False にする (他の高速化を止めないため)。

	Args:
		name: 機能名 (記録に使う)
		action: 成功なら True、適用できなければ False を返す処理
	Returns:
		適用できたら True
	Raises:
		なし
	Example:
		_attempt("player_cache", _enable_player_cache)
	"""
	try:
		return bool(action())
	except Exception as error:  # yt-dlp の内部構成の変化などは標準の動作に戻すだけで、起動は止めない
		log(f"{name}: {type(error).__name__}: {error}")
		return False


def _enable_player_cache() -> bool:
	"""
	yt-dlp の前処理済みプレイヤーのキャッシュを有効にする。既定では解読のたびに Deno がプレイヤーを前処理し直す。
	- yt-dlp は古い版を消さないため、warm_up で掃除する

	Returns:
		差し替えたら True。差し替え先が無ければ False
	Raises:
		ImportError: yt-dlp の内部構成が変わった場合 (呼び出し側の _attempt が False にする)
	Example:
		_enable_player_cache() -> True
	"""
	from yt_dlp.extractor.youtube.jsc._builtin.ejs import EJSBaseJCP

	if not hasattr(EJSBaseJCP, "_ENABLE_PREPROCESSED_PLAYER_CACHE"):
		return False
	EJSBaseJCP._ENABLE_PREPROCESSED_PLAYER_CACHE = True
	return True


def _pin_premium_status(premium: str) -> bool:
	"""
	yt-dlp の YouTube Premium の判定を設定値で固定する。auto なら何もしない。
	- 固定すると判定に使う初期データ (/next API) が不要になり、stream_options が取得を省く
	- ログインしていなければ yes でも Premium として扱わない (yt-dlp の判定と同じ)

	Args:
		premium: "yes" / "no" / "auto"
	Returns:
		固定したら True。auto、解釈できない値、差し替え先が無い場合は False
	Raises:
		ImportError: yt-dlp の内部構成が変わった場合 (呼び出し側の _attempt が False にする)
	Example:
		_pin_premium_status("yes") -> True
	"""
	if premium not in (PREMIUM_YES, PREMIUM_NO):
		return False
	from yt_dlp.extractor.youtube import YoutubeIE

	if not callable(getattr(YoutubeIE, "_is_premium_subscriber", None)):
		return False
	is_premium = premium == PREMIUM_YES

	def _is_premium_subscriber(self: Any, *args: Any, **kwargs: Any) -> bool:
		"""
		固定した判定。
		- 引数 (今の yt-dlp では initial_data) は使わない。可変長で受け、yt-dlp の引数の変更で TypeError にしない

		Args:
			args: yt-dlp が渡す位置引数 (使わない)
			kwargs: yt-dlp が渡すキーワード引数 (使わない)
		Returns:
			Premium として扱うなら True
		Example:
			YoutubeIE._is_premium_subscriber(ie, initial_data) -> True
		"""
		return is_premium and bool(self.is_authenticated)

	YoutubeIE._is_premium_subscriber = _is_premium_subscriber
	return True


class PlayerUrlMemory:
	"""
	プレイヤーの URL を期限付きで 1 つずつ覚える。予備設定の実行スレッドからも読むため、ロックで守る。
	- 期限 (ttl) を過ぎても stale_limit までは URL を返し、取り直しの印を付ける (get の 2 番目の値)。
		呼び出し側は今の要求でそのまま使い、応答の後に取り直す (要求の待ちに iframe_api の取得を入れない)
	- stale_limit を過ぎた URL は捨てて None を返す

	Attributes:
		ttl: 取り直さずに使う秒数
		stale_limit: 取り直しの印を付けて使ってよい上限の秒数 (覚えた時点から。ttl 以上)
		clock: 今の時刻 (秒) を返す関数。試験で差し替える
	Example:
		memory = PlayerUrlMemory(600.0)
		memory.put(("",), "https://www.youtube.com/s/player/abc/base.js")
		memory.get(("",)) -> ("https://www.youtube.com/s/player/abc/base.js", False)
	"""

	def __init__(
		self, ttl: float, clock: Callable[[], float] = time.monotonic, stale_limit: float | None = None,
	) -> None:
		"""
		Args:
			ttl: 取り直さずに使う秒数
			clock: 今の時刻 (秒) を返す関数
			stale_limit: 期限切れでも使ってよい上限の秒数。None なら PLAYER_URL_STALE_LIMIT_SECONDS (ttl より短ければ ttl)
		Example:
			PlayerUrlMemory(600.0, stale_limit=3600.0)
		"""
		self.ttl = ttl
		self.stale_limit = max(ttl, PLAYER_URL_STALE_LIMIT_SECONDS if stale_limit is None else stale_limit)
		self.clock = clock
		self._lock = threading.Lock()
		self._entries: dict[tuple[str, ...], tuple[str, float]] = {}
		# 期限切れのまま返し、取り直しを待っている鍵
		self._due: set[tuple[str, ...]] = set()

	def get(self, key: tuple[str, ...]) -> tuple[str | None, bool]:
		"""
		覚えた URL を返す。期限切れなら取り直しの印を付ける。

		Args:
			key: URL を組み立てる設定
		Returns:
			(URL, 期限切れか) の組。無い、または stale_limit を過ぎていれば (None, False)
		Example:
			url, stale = memory.get(("", ""))
		"""
		with self._lock:
			entry = self._entries.get(key)
			if entry is None:
				return None, False
			url, stored_at = entry
			age = self.clock() - stored_at
			if age >= self.stale_limit:
				del self._entries[key]
				self._due.discard(key)
				return None, False
			if age >= self.ttl:
				self._due.add(key)
				return url, True
			return url, False

	def has(self, key: tuple[str, ...]) -> bool:
		"""
		使ってよい URL を覚えているか (期限切れでも stale_limit まで) を返す。取り直しの印は付けない。

		Args:
			key: URL を組み立てる設定
		Returns:
			get が URL を返すなら True
		Example:
			memory.has(("", "")) -> True
		"""
		with self._lock:
			entry = self._entries.get(key)
			return entry is not None and self.clock() - entry[1] < self.stale_limit

	def put(self, key: tuple[str, ...], url: str) -> None:
		"""Args: key は URL を組み立てる設定、url は覚える URL。取り直しの印は外す"""
		with self._lock:
			self._entries[key] = (url, self.clock())
			self._due.discard(key)

	def refresh_due(self) -> bool:
		"""Returns: 期限切れのまま返して、取り直しを待っている鍵があれば True。Example: memory.refresh_due() -> False"""
		with self._lock:
			return bool(self._due)

	def clear(self) -> None:
		"""覚えた URL と取り直しの印をすべて捨てる"""
		with self._lock:
			self._entries.clear()
			self._due.clear()


class StsMemory:
	"""
	プレイヤーの鍵 (版と種類) ごとの署名の時刻 (STS) を、プロセス全体で覚える。予備設定の実行スレッドからも使うため、ロックで守る。
	- STS は鍵で決まるため、期限を持たない。件数はプレイヤーの更新ごとに 1 つずつ増えるだけ

	Example:
		memory = StsMemory()
		memory.put("e7620c75-main", 20419)
		memory.get("e7620c75-main") -> 20419
	"""

	def __init__(self) -> None:
		"""空の記憶を作る。Example: StsMemory()"""
		self._lock = threading.Lock()
		self._values: dict[str, int] = {}

	def get(self, key: str) -> int | None:
		"""Args: key はプレイヤーの鍵。Returns: 覚えた STS。無ければ None"""
		with self._lock:
			return self._values.get(key)

	def put(self, key: str, value: int) -> None:
		"""Args: key はプレイヤーの鍵、value は STS"""
		with self._lock:
			self._values[key] = value

	def clear(self) -> None:
		"""覚えた STS をすべて捨てる (試験のため)"""
		with self._lock:
			self._values.clear()


# プロセス全体で共有する、iframe_api から読んだプレイヤーの URL の記憶 (_supply_player_url が使う)
PLAYER_URLS = PlayerUrlMemory(PLAYER_URL_TTL_SECONDS)
# プロセス全体で共有する STS の記憶 (_memoize_signature_timestamp が使う)
STS_VALUES = StsMemory()
# 差し替える前の yt-dlp の _extract_player_url。覚えた URL から、クライアントに合うプレイヤーの URL を組み立てるのに使う
_original_extract_player_url: Callable[..., Any] | None = None


def forget_player_url() -> None:
	"""
	覚えたプレイヤーの URL を捨てる。解決が失敗したら呼び、次の解決で iframe_api から読み直させる。
	- 古い版が失敗の原因でも、取り直しの次の要求から新しい版を使うため

	Example:
		speedups.forget_player_url()
	"""
	PLAYER_URLS.clear()


def _download_iframe_player_url(ie: Any, video_id: Any) -> str | None:
	"""
	iframe_api から今のプレイヤーの版を読み、web の ytcfg と同じ形のプレイヤーの URL の道筋を返す。通信は 1 回。

	Args:
		ie: YouTube の extractor (通信に使う)
		video_id: 動画 ID (yt-dlp の記録の表示に使う)。無ければ None
	Returns:
		"/s/player/<版>/player_ias.vflset/en_US/base.js" の形の道筋。取れなければ None
	Raises:
		なし (通信の失敗は yt-dlp が警告にし、None を返す)
	Example:
		_download_iframe_player_url(ie, "dQw4w9WgXcQ") -> "/s/player/32ecd6ef/player_ias.vflset/en_US/base.js"
	"""
	webpage = ie._download_webpage(IFRAME_API_URL, video_id, note="Downloading iframe API JS", fatal=False)
	if not isinstance(webpage, str):
		return None
	match = IFRAME_PLAYER_ID_PATTERN.search(webpage)
	if match is None:
		return None
	return f"/s/player/{match.group(1)}/{IFRAME_PLAYER_PATH}"


def _remembered_iframe_player_url(ie: Any, video_id: Any) -> str | None:
	"""
	覚えた iframe_api のプレイヤーの URL を返す。無ければ取って覚える。期限切れの URL もそのまま返す (取り直しは応答の後)。
	- 覚えるのは URL が得られたときだけ。None (取得の失敗) は覚えない

	Args:
		ie: YouTube の extractor
		video_id: 動画 ID。無ければ None
	Returns:
		プレイヤーの URL の道筋。取れなければ None
	Raises:
		なし
	Example:
		_remembered_iframe_player_url(ie, "dQw4w9WgXcQ") -> "/s/player/32ecd6ef/player_ias.vflset/en_US/base.js"
	"""
	remembered, _stale = PLAYER_URLS.get(IFRAME_PLAYER_KEY)
	if remembered is not None:
		return remembered
	url = _download_iframe_player_url(ie, video_id)
	if url:
		PLAYER_URLS.put(IFRAME_PLAYER_KEY, url)
	return url


def _supply_player_url() -> bool:
	"""
	yt-dlp がクライアントの ytcfg からプレイヤーの URL を得られないとき、iframe_api の版で補う。
	- 解決用は player_skip で webpage と configs を省くため、ytcfg が空になる。yt-dlp は 2026-12 から
		iframe_api での補いをやめたため、補わないと署名付きの形式がすべて飛ばされ、予備設定に回っていた
	- 補うときは、iframe_api の版から web の ytcfg と同じ形の PLAYER_JS_URL を作って元の処理に渡す。
		クライアントごとの種類の選び方 (tv、tcl など) と raw の扱いは yt-dlp に任せる
	- iframe_api の版は PLAYER_URL_TTL_SECONDS 秒だけ覚え、解決のたびに取らない
	- ytcfg に URL があれば (予備設定など) 何もしない

	Returns:
		差し替えたら True。差し替え先が無ければ False
	Raises:
		ImportError: yt-dlp の内部構成が変わった場合 (呼び出し側の _attempt が False にする)
	Example:
		_supply_player_url() -> True
	"""
	from yt_dlp.extractor.youtube import YoutubeIE

	global _original_extract_player_url
	original = getattr(YoutubeIE, "_extract_player_url", None)
	if not callable(original):
		return False

	def _extract_player_url(self: Any, *ytcfgs: Any, **kwargs: Any) -> Any:
		"""
		ytcfg からプレイヤーの URL を取り、無ければ iframe_api の版で補う。

		Args:
			ytcfgs: yt-dlp が渡す ytcfg
			kwargs: yt-dlp が渡すキーワード引数 (raw、client、video_id など。そのまま元の処理へ渡す)
		Returns:
			プレイヤーの URL (raw なら道筋)。補えなければ None
		Example:
			YoutubeIE._extract_player_url(ie, {}, {}, client="web_music", video_id="dQw4w9WgXcQ") -> "https://www.youtube.com/s/player/..."
		"""
		url = original(self, *ytcfgs, **kwargs)
		if url:
			return url
		supplied = _remembered_iframe_player_url(self, kwargs.get("video_id"))
		if not supplied:
			return url
		return original(self, {YTCFG_PLAYER_URL_KEY: supplied}, **kwargs)

	YoutubeIE._extract_player_url = _extract_player_url
	_original_extract_player_url = original
	return True


def _player_url_from(ie: Any, path: str) -> Any:
	"""
	iframe_api の道筋から、yt-dlp が解決で使うプレイヤーの URL を組み立てる。通信しない (種類の強制の設定によっては STS を求める)。

	Args:
		ie: YouTube の extractor
		path: _download_iframe_player_url の道筋
	Returns:
		プレイヤーの URL
	Raises:
		Exception: yt-dlp の内部 API の失敗
	Example:
		_player_url_from(ie, "/s/player/32ecd6ef/player_ias.vflset/en_US/base.js") -> "https://www.youtube.com/s/player/32ecd6ef/tv-player-ias.vflset/tv-player-ias.js"
	"""
	if _original_extract_player_url is None:
		return None
	return _original_extract_player_url(ie, {YTCFG_PLAYER_URL_KEY: path})


def current_player_url(ie: Any) -> str | None:
	"""
	今の解決で使うプレイヤーの URL を返す (iframe_api の版。覚えた値があればそれを使う)。
	- 解決と同じインスタンスの extractor を使うため、種類を選ぶ設定 (player_js_variant など) も解決と同じになる

	Args:
		ie: 解決用の YoutubeDL の YouTube の extractor (初期化済み)
	Returns:
		プレイヤーの URL。差し替えが無い、取れなければ None
	Raises:
		Exception: yt-dlp の内部 API の失敗 (呼び出し側で記録する)
	Example:
		speedups.current_player_url(ydl.get_info_extractor("Youtube")) -> "https://www.youtube.com/s/player/<版>/..."
	"""
	if _original_extract_player_url is None:
		return None
	path = _remembered_iframe_player_url(ie, None)
	if not path:
		return None
	url = _player_url_from(ie, path)
	return url if isinstance(url, str) and url else None


def player_url_refresh_due() -> bool:
	"""
	期限切れのまま使ったプレイヤーの URL があり、応答の後に取り直すべきかを返す。通信しない。

	Returns:
		取り直しを待っている URL があれば True
	Raises:
		なし
	Example:
		if speedups.player_url_refresh_due(): speedups.refresh_player_url(worker.stream)
	"""
	return PLAYER_URLS.refresh_due()


def player_url_missing() -> bool:
	"""
	使ってよいプレイヤーの URL を覚えていないか (次の解決が iframe_api を取ることになるか) を返す。通信しない。
	- 期限切れでも、次の解決がそのまま使える間は False。取り直しの印も付けない

	Returns:
		覚えていなければ True。差し替えが無い場合は False
	Raises:
		なし
	Example:
		speedups.player_url_missing() -> False
	"""
	return _original_extract_player_url is not None and not PLAYER_URLS.has(IFRAME_PLAYER_KEY)


def _prepare_changed_player(ydl: Any, ie: Any, path: str) -> None:
	"""
	新しい版のプレイヤーの STS を求め、常駐 Deno に読み込ませる。refresh_player_url が、新しい URL を覚える前に呼ぶ。
	- STS は、ディスクに覚えていなければプレイヤーの JS の取得 (通信 1 回) で求める。常駐 Deno にはその JS を渡し、取り直さない
	- 失敗しても例外を送出しない (次の解決が求め直す)

	Args:
		ydl: 取り直しのスレッドが持つ YoutubeDL
		ie: ydl の YouTube の extractor
		path: _download_iframe_player_url の道筋
	Returns:
		なし
	Raises:
		なし (失敗は標準エラーへ記録する)
	Example:
		_prepare_changed_player(ydl, ie, "/s/player/32ecd6ef/player_ias.vflset/en_US/base.js")
	"""
	try:
		player_url = _player_url_from(ie, path)
		if not isinstance(player_url, str) or not player_url:
			return
		ie._extract_signature_timestamp(None, player_url, None, fatal=False)
		# 登録できた (Deno があり、yt-dlp の内部構成が合う) ときだけ読み込まれている
		resident_jsc = sys.modules.get(RESIDENT_JSC_MODULE)
		if resident_jsc is not None:
			resident_jsc.preload(ydl, player_url, RESIDENT_WARMUP_TIMEOUT_SECONDS)
	except Exception as error:  # 準備できなくても、次の解決が求め直すだけ
		log(f"player_prepare: {type(error).__name__}: {error}")


def promote_prepared_player() -> None:
	"""
	準備しておいた常駐 Deno があれば、今のものと入れ替える。解決をしていないメインスレッドが、応答の後に呼ぶ。
	- 新しいプレイヤーの解決が来れば自動で入れ替わる。来ない間に 2 つの Deno を動かし続けないために呼ぶ

	Returns:
		なし
	Raises:
		なし
	Example:
		speedups.promote_prepared_player()
	"""
	resident_jsc = sys.modules.get(RESIDENT_JSC_MODULE)
	if resident_jsc is not None:
		_attempt("player_promote", resident_jsc.promote)


def refresh_player_url(ydl: Any, include_missing: bool = False, with_sts: bool = True) -> str:
	"""
	プレイヤーの URL が期限切れなら iframe_api から取り直して覚える。版が替わっていれば、STS を求めて常駐 Deno に読み込ませてから覚える。
	- 通信は iframe_api の 1 回
	- 新しい URL を覚えるのは準備 (_prepare_changed_player) の後。準備の間に来た解決は古い URL ですぐ通り、同じ JS を二重に取らない
	- with_sts が False なら準備せずに覚え、次の解決に任せる
	- 失敗しても覚えた URL はそのまま残す (次の解決はその URL を使い、印も残る)
	- 時間の上限を持たない (止まれば socket_timeout × 取り直しの回数かかる)。要求に応える途中のスレッドで呼ばず、
		専用のスレッドで呼ぶこと。ydl はそのスレッドで作ったもの (スレッド間で共有しないため)

	Args:
		ydl: 解決用と同じ設定の YoutubeDL
		include_missing: True なら、覚えていないときも取る (温め)。False なら期限切れのときだけ
		with_sts: 版が替わったときに STS と常駐 Deno も準備するか
	Returns:
		"fresh" (取り直す必要が無い)、"kept" (取り直したが版は同じ)、"changed" (新しい版、または覚えていなかった)、
		"failed" (取れなかった)、
		"unsupported" (差し替えが無い)
	Raises:
		なし (失敗は標準エラーへ記録する)
	Example:
		speedups.refresh_player_url(worker.stream) -> "kept"
	"""
	if _original_extract_player_url is None:
		return "unsupported"
	try:
		before, stale = PLAYER_URLS.get(IFRAME_PLAYER_KEY)
		if not stale and (before is not None or not include_missing):
			return "fresh"
		ie = ydl.get_info_extractor(YOUTUBE_IE_KEY)
		path = _download_iframe_player_url(ie, None)
		if not path:
			log("player_url_refresh: not found")
			return "failed"
		if path != before and with_sts:
			_prepare_changed_player(ydl, ie, path)
		PLAYER_URLS.put(IFRAME_PLAYER_KEY, path)
		return "kept" if path == before else "changed"
	except Exception as error:  # 取り直せなくても、覚えた URL で解決を続ける
		log(f"player_url_refresh: {type(error).__name__}: {error}")
		return "failed"


def _valid_sts(value: Any) -> bool:
	"""Args: value は STS の候補。Returns: 正の整数 (bool でない) なら True。Example: _valid_sts(20419) -> True"""
	return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _memoize_signature_timestamp() -> bool:
	"""
	yt-dlp の STS の記憶 (extractor のインスタンスの中だけ) を、プロセス全体の記憶 (STS_VALUES) とディスクで補う。
	- yt-dlp は STS を求めるとき、まずインスタンスの記憶 (_load_player_data_from_cache) を見て、無ければプレイヤーの JS を取る。
		ここを包み、インスタンスに無ければプロセス全体の記憶、次にディスク (STS_CACHE_SECTION) を見る
	- 求めた STS (_store_player_data_to_cache) はプロセス全体の記憶とディスクにも入れる
	- 鍵はプレイヤーの版と種類 (_player_js_cache_key)。STS はこの組で決まる
	- STS 以外の記憶 (解読の結果など) と、追加の鍵を持つ呼び出しは今までどおり
	- 補う処理の失敗は記録して元の結果を返す (プレイヤーの JS を取り直すだけ)

	Returns:
		差し替えたら True。差し替え先が無ければ False
	Raises:
		ImportError: yt-dlp の内部構成が変わった場合 (呼び出し側の _attempt が False にする)
	Example:
		_memoize_signature_timestamp() -> True
	"""
	from yt_dlp.extractor.youtube import YoutubeIE

	original_load = getattr(YoutubeIE, "_load_player_data_from_cache", None)
	original_store = getattr(YoutubeIE, "_store_player_data_to_cache", None)
	key_of = getattr(YoutubeIE, "_player_js_cache_key", None)
	if not callable(original_load) or not callable(original_store) or not callable(key_of):
		return False

	def _load_player_data_from_cache(self: Any, name: Any, player_url: Any, *cache_keys: Any, **kwargs: Any) -> Any:
		"""
		インスタンスの記憶に無い STS を、プロセス全体の記憶とディスクから返す。

		Args:
			name: 記憶の名前 (sts など)
			player_url: プレイヤーの URL
			cache_keys: 追加の鍵 (STS では無い)
			kwargs: yt-dlp が渡すキーワード引数 (use_disk_cache)
		Returns:
			覚えた値。無ければ None
		Example:
			YoutubeIE._load_player_data_from_cache(ie, "sts", player_url) -> 20419
		"""
		data = original_load(self, name, player_url, *cache_keys, **kwargs)
		if data is not None or name != STS_DATA_NAME or cache_keys:
			return data
		try:
			key = self._player_js_cache_key(player_url)
			value = STS_VALUES.get(key)
			if value is None:
				value = self.cache.load(STS_CACHE_SECTION, key)
				if not _valid_sts(value):
					return None
				STS_VALUES.put(key, value)
			# 次からはインスタンスの記憶で返す (元の処理は use_disk_cache が無ければディスクに書かない)
			original_store(self, value, name, player_url)
			return value
		except Exception as error:  # 読めなければプレイヤーの JS から求め直すだけ
			log(f"sts_memory: load: {type(error).__name__}: {error}")
			return None

	def _store_player_data_to_cache(
		self: Any, data: Any, name: Any, player_url: Any, *cache_keys: Any, **kwargs: Any,
	) -> Any:
		"""
		求めた STS をプロセス全体の記憶とディスクにも入れる。

		Args:
			data: 覚える値
			name: 記憶の名前 (sts など)
			player_url: プレイヤーの URL
			cache_keys: 追加の鍵 (STS では無い)
			kwargs: yt-dlp が渡すキーワード引数 (use_disk_cache)
		Returns:
			元の処理の戻り値
		Example:
			YoutubeIE._store_player_data_to_cache(ie, 20419, "sts", player_url)
		"""
		result = original_store(self, data, name, player_url, *cache_keys, **kwargs)
		if name != STS_DATA_NAME or cache_keys or not _valid_sts(data):
			return result
		try:
			key = self._player_js_cache_key(player_url)
			if STS_VALUES.get(key) != data:
				STS_VALUES.put(key, data)
				self.cache.store(STS_CACHE_SECTION, key, data)
		except Exception as error:  # 覚えられなければ、次のワーカーがプレイヤーの JS から求め直すだけ
			log(f"sts_memory: store: {type(error).__name__}: {error}")
		return result

	YoutubeIE._load_player_data_from_cache = _load_player_data_from_cache
	YoutubeIE._store_player_data_to_cache = _store_player_data_to_cache
	return True


def _register_resident_jsc() -> bool:
	"""
	常駐 Deno の JS チャレンジプロバイダを yt-dlp に登録する。YoutubeDL の生成より前に呼ぶ。
	- Deno が PATH に無ければ登録しない (標準のプロバイダも Deno を使えないため、yt-dlp の既定の動作に任せる)
	- resident_jsc の import でプロバイダが登録される

	Returns:
		登録したら True。Deno が無ければ False
	Raises:
		ImportError: yt-dlp の内部構成が変わった場合 (呼び出し側の _attempt が False にする)
	Example:
		_register_resident_jsc() -> True
	"""
	if shutil.which(DENO_COMMAND) is None:
		log(f"resident_jsc: {DENO_COMMAND} が PATH にありません")
		return False
	import resident_jsc  # noqa: F401  import で登録される

	return True


def apply(config: SpeedupConfig) -> dict[str, bool]:
	"""
	プロセス全体に効く高速化を適用する。YoutubeDL の生成より前に 1 回だけ呼ぶ。

	Args:
		config: 高速化の設定
	Returns:
		機能名と適用の成否 (player_cache、premium_pin、player_url_memory、sts_memory、resident_jsc)
	Raises:
		なし (各機能の失敗は False にする)
	Example:
		apply(SpeedupConfig(cookies=None, premium="auto"))["player_url_memory"] -> True
	"""
	return {
		"player_cache": _attempt("player_cache", _enable_player_cache),
		"premium_pin": _attempt("premium_pin", lambda: _pin_premium_status(config.premium)),
		"player_url_memory": _attempt("player_url_memory", _supply_player_url),
		"sts_memory": _attempt("sts_memory", _memoize_signature_timestamp),
		"resident_jsc": _attempt("resident_jsc", _register_resident_jsc),
	}


def stream_options(config: SpeedupConfig, applied: dict[str, bool]) -> dict[str, Any]:
	"""
	解決用の YoutubeDL に足すオプションを返す。
	- Cookie があるときだけ web_music を使い、webpage と configs の取得を省く (ログイン Cookie が前提)
	- Premium の判定を固定できたときだけ初期データの取得も省く。固定できなければ省かない
		(初期データが無いと Premium と判定されず、高音質の形式を選ばなくなるため)

	Args:
		config: 高速化の設定
		applied: apply の戻り値
	Returns:
		足すオプションの辞書。Cookie が無ければ空
	Raises:
		なし
	Example:
		stream_options(SpeedupConfig("firefox", "auto"), applied)["extractor_args"]["youtube"]["player_client"] -> ["web_music"]
	"""
	if not config.cookies:
		return {}
	player_skip = list(COOKIE_PLAYER_SKIP)
	if applied.get("premium_pin"):
		player_skip.append(SKIP_INITIAL_DATA)
	return {
		"extractor_args": {
			"youtube": {"player_client": list(COOKIE_PLAYER_CLIENTS), "player_skip": player_skip},
		},
	}


def fallback_options(options: dict[str, Any]) -> dict[str, Any]:
	"""
	解決に失敗した後に使う予備設定を返す。extractor_args を外し (yt-dlp の既定のクライアント)、Chrome の TLS 偽装を付ける。

	Args:
		options: 解決用のオプション
	Returns:
		予備設定の辞書。Cookie などの他の設定は引き継ぐ
	Raises:
		ImportError: yt-dlp に TLS 偽装の API が無い場合
	Example:
		fallback_options({"quiet": True, "extractor_args": {}}) -> {"quiet": True, "impersonate": ImpersonateTarget(...)}
	"""
	from yt_dlp.networking.impersonate import ImpersonateTarget

	result = {key: value for key, value in options.items() if key != "extractor_args"}
	result["impersonate"] = ImpersonateTarget.from_str(FALLBACK_IMPERSONATE)
	return result


def _prune_player_cache(ydl: Any) -> bool:
	"""
	前処理済みプレイヤーのキャッシュを、新しい PLAYER_CACHE_KEEP 版だけ残して消す。

	Args:
		ydl: キャッシュの場所を持つ YoutubeDL
	Returns:
		すべて消せたら True
	Raises:
		ImportError / AttributeError: player_cache_files と同じ (呼び出し側の _attempt が False にする)
	Example:
		_prune_player_cache(ydl) -> True
	"""
	succeeded = True
	for path in player_cache_files(ydl)[PLAYER_CACHE_KEEP:]:
		try:
			# 他のワーカーが同時に消した場合も成功とみなす
			path.unlink(missing_ok=True)
		except OSError as error:
			log(f"player_cache_prune: {path.name}: {error}")
			succeeded = False
	return succeeded


def connection_targets(
	stream: Any, flat: Any, cookies: bool, pinned: Iterable[Any] = (), searcher: Any | None = None,
) -> list[tuple[Any, tuple[str, ...]]]:
	"""
	接続を温める YoutubeDL と URL の組を返す。解決用は Cookie があれば web_music の API のホストも温める。
	- 並びは解決用、検索用、一覧用、形式を固定した解決用 (pinned) の順
		(合計の上限があるとき、`?p` で待たせる方を先に温めるため)
	- 検索用と一覧用は www のホストだけを温める。pinned は解決用と同じ URL を温める

	Args:
		stream: 解決用の YoutubeDL
		flat: 一覧用の YoutubeDL
		cookies: Cookie を使うなら True
		pinned: 形式を固定した解決用の YoutubeDL (stream を含めない)。既定は無し
		searcher: 検索用の YoutubeDL。None なら温めない
	Returns:
		warm_up_connections に渡す一覧
	Raises:
		なし
	Example:
		connection_targets(worker.stream, worker.flat, True, searcher=worker.searcher)
		connection_targets(worker.stream, worker.flat, False, [pinned_251], worker.searcher)
	"""
	stream_urls = (WARMUP_URL, WARMUP_MUSIC_URL) if cookies else (WARMUP_URL,)
	searchers = [] if searcher is None else [(searcher, (WARMUP_URL,))]
	return [
		(stream, stream_urls), *searchers, (flat, (WARMUP_URL,)), *((instance, stream_urls) for instance in pinned),
	]


def warm_up_connections(targets: list[tuple[Any, tuple[str, ...]]], total_limit: float | None = None) -> bool:
	"""
	Cookie を読み込み、各 URL のホストへの接続を確立しておく。接続は YoutubeDL ごとに使い回される。
	- 失敗しても最初の要求で読み込み直し、接続し直すだけなので、記録して続ける
	- 1 URL ごとの上限は WARMUP_TIMEOUT_SECONDS。total_limit があれば合計の残りで切り詰め、使い切ったら残りの URL は飛ばす
	- YoutubeDL を作ったスレッドで呼ぶ (スレッド間で共有しないため)

	Args:
		targets: YoutubeDL と、接続しておく URL の組の一覧
		total_limit: 合計の上限秒数。None なら URL ごとの上限だけ
	Returns:
		すべて成功したら True (飛ばした URL があれば False)
	Raises:
		ImportError: yt-dlp に Request が無い場合 (起動時は呼び出し側の _attempt が False にする)
	Example:
		warm_up_connections([(ydl, (WARMUP_URL,))]) -> True
		warm_up_connections(connection_targets(stream, flat, True), 3.0) -> True
	"""
	from yt_dlp.networking import Request

	deadline = None if total_limit is None else time.monotonic() + total_limit
	succeeded = True
	for ydl, urls in targets:
		try:
			# cookiejar は最初の参照で読み込まれる。最初の要求の待ちを減らすため、ここで読ませる
			_ = ydl.cookiejar
		except Exception as error:  # Cookie の読み込みの失敗は抽出時に再試行される
			log(f"connection_warmup: cookie: {type(error).__name__}: {error}")
			succeeded = False
		for url in urls:
			timeout = WARMUP_TIMEOUT_SECONDS if deadline is None else min(WARMUP_TIMEOUT_SECONDS, deadline - time.monotonic())
			if timeout <= 0:
				log(f"connection_warmup: {url}: skipped (time limit)")
				succeeded = False
				continue
			try:
				with ydl.urlopen(Request(url, extensions={"timeout": timeout})) as response:
					response.read()
			except Exception as error:  # 接続の失敗は抽出時に接続し直すだけ
				log(f"connection_warmup: {url}: {type(error).__name__}: {error}")
				succeeded = False
	return succeeded


def _warm_up_resident_jsc(ydl: Any, applied: dict[str, bool]) -> bool:
	"""
	常駐 Deno を起動し、今の解決で使うプレイヤー (取れなければキャッシュの最新の版) を読み込ませる。

	Args:
		ydl: 解決用の YoutubeDL
		applied: apply の戻り値
	Returns:
		準備できたら True。常駐 Deno が無い、プレイヤーを決められない場合は False
	Raises:
		なし (resident_jsc.warm_up が失敗を False にする)
	Example:
		_warm_up_resident_jsc(stream, applied) -> True
	"""
	if not applied.get("resident_jsc"):
		return False
	import resident_jsc

	return resident_jsc.warm_up(ydl, RESIDENT_WARMUP_TIMEOUT_SECONDS, current_player_url)


def _warm_up_signature_timestamp(ydl: Any, applied: dict[str, bool]) -> bool:
	"""
	今の解決で使うプレイヤーの STS を求めておく (最初の解決でプレイヤーの JS を取らずに済むようにする)。
	- プレイヤーの URL は覚えた値 (常駐 Deno の準備で取ったもの) を使う。無ければ iframe_api から取る
	- STS はプロセス全体の記憶かディスクにあれば通信しない。無ければプレイヤーの JS を 1 回取り、ディスクにも覚える
		(同じ版のあいだ、ワーカーを起動し直しても取らない)

	Args:
		ydl: 解決用の YoutubeDL
		applied: apply の戻り値
	Returns:
		STS を求められたら True。STS の記憶を差し替えていない、プレイヤーの URL を取れない場合は False
	Raises:
		Exception: yt-dlp の内部 API の失敗 (呼び出し側の _attempt が False にする)
	Example:
		_warm_up_signature_timestamp(stream, applied) -> True
	"""
	if not applied.get("sts_memory"):
		return False
	ie = ydl.get_info_extractor(YOUTUBE_IE_KEY)
	ie.initialize()
	player_url = current_player_url(ie)
	if player_url is None:
		return False
	return _valid_sts(ie._extract_signature_timestamp(None, player_url, None, fatal=False))


def warm_up(
	stream: Any, flat: Any, config: SpeedupConfig, applied: dict[str, bool], searcher: Any | None = None,
) -> dict[str, bool]:
	"""
	起動時の準備をする。最初の要求の待ちを減らす。YoutubeDL を作ったスレッドで呼ぶ。
	- 掃除は常駐 Deno の準備より前に行う。準備で読むのは今の版で、ふつうは新しい方の版として残る。
		消えていても、準備がプレイヤーを取得して前処理し直すだけ
	- 常駐 Deno の準備はプレイヤーの URL を iframe_api から取る (プレイヤーの URL の記憶にも入り、最初の解決で取らずに済む)
	- STS の準備は常駐 Deno の準備の後に行う (取ったプレイヤーの URL を使い回す)

	Args:
		stream: 解決用の YoutubeDL
		flat: 一覧用の YoutubeDL
		config: 高速化の設定
		applied: apply の戻り値
		searcher: 検索用の YoutubeDL。None なら温めない
	Returns:
		機能名と成否 (connection_warmup、player_cache_prune、resident_jsc_warmup、sts_warmup)
	Raises:
		なし (各機能の失敗は False にする)
	Example:
		warm_up(worker.stream, worker.flat, config, applied, worker.searcher)["connection_warmup"] -> True
	"""
	targets = connection_targets(stream, flat, bool(config.cookies), searcher=searcher)
	return {
		"connection_warmup": _attempt("connection_warmup", lambda: warm_up_connections(targets)),
		"player_cache_prune": _attempt("player_cache_prune", lambda: _prune_player_cache(stream)),
		"resident_jsc_warmup": _attempt("resident_jsc_warmup", lambda: _warm_up_resident_jsc(stream, applied)),
		"sts_warmup": _attempt("sts_warmup", lambda: _warm_up_signature_timestamp(stream, applied)),
	}


def shutdown(applied: dict[str, bool]) -> None:
	"""
	常駐 Deno を止める。ワーカーの終了時に呼ぶ。

	Args:
		applied: apply の戻り値
	Returns:
		なし
	Raises:
		なし (失敗は記録するだけ。プロセスの終了でパイプが閉じ、Deno も終了する)
	Example:
		shutdown(applied)
	"""
	if not applied.get("resident_jsc"):
		return

	def stop() -> bool:
		"""常駐 Deno を止める。Returns: 常に True"""
		import resident_jsc

		resident_jsc.shutdown()
		return True

	_attempt("shutdown", stop)
