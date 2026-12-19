"""
試験の共通の部品。偽の yt_dlp、Deno を PATH にあるものとして扱う fixture、実時間で待つ補助。
- yt-dlp の内部 API は sys.modules に置いた偽のモジュールで差し替え、同じプロセスの中で試す
- 試験のモジュールは from conftest import ... で補助を読み込む (fixture は pytest が渡す)
"""
import functools
import json
import os
import subprocess
import sys
import threading
import time
import types
from pathlib import Path
from typing import Any

import pytest

import speedups

ROOT = Path(__file__).resolve().parent.parent
STUB = Path(__file__).resolve().parent / "stub"
# 子プロセスの応答を待つ上限 (秒)。CI の遅い環境でも足りる長さにし、固まったワーカーで試験が止まり続けるのを防ぐ
READ_TIMEOUT_SECS = 20.0


class FakeDownloadError(Exception):
	"""yt_dlp.utils.DownloadError の代用"""


class FakeCookieLoadError(Exception):
	"""yt_dlp.cookies.CookieLoadError の代用"""


class FakeImpersonateTarget:
	"""yt_dlp.networking.impersonate.ImpersonateTarget の代用。from_str の引数を保持する"""

	def __init__(self, client: str) -> None:
		"""Args: client は偽装先の名前"""
		self.client = client

	@classmethod
	def from_str(cls, value: str) -> "FakeImpersonateTarget":
		"""Args: value は偽装先の名前。Returns: 生成したインスタンス"""
		return cls(value)


class FakeRequest:
	"""yt_dlp.networking.Request の代用"""

	def __init__(self, url: str, extensions: dict[str, Any] | None = None) -> None:
		"""Args: url は宛先、extensions は timeout などの追加設定"""
		self.url = url
		self.extensions = extensions or {}


def install_fake_yt_dlp(monkeypatch: pytest.MonkeyPatch, *, internals: bool = True) -> types.SimpleNamespace:
	"""
	偽の yt_dlp を sys.modules に置く。実物や過去の import の残りは試験の間だけ取り除く。

	Args:
		monkeypatch: pytest の monkeypatch
		internals: False なら最上位のモジュールだけを置き、内部 API の import を失敗させる
	Returns:
		偽のクラスを属性に持つ名前空間 (YoutubeIE、EJSBaseJCP、YoutubeDL、calls)
	Example:
		fake = install_fake_yt_dlp(monkeypatch)
	"""
	for name in list(sys.modules):
		if name == "yt_dlp" or name.startswith("yt_dlp.") or name == "resident_jsc":
			monkeypatch.delitem(sys.modules, name)

	calls: list[dict[str, Any]] = []

	class YoutubeDL:
		"""YoutubeDL の代用。impersonate の無い設定では解決に失敗する"""

		def __init__(self, params: dict[str, Any]) -> None:
			"""Args: params は YoutubeDL のオプション"""
			self.params = params

		@functools.cached_property
		def _request_director(self) -> Any:
			"""実物と同じく cached_property にする (接続の張り直しの対象)。Returns: 新しい FakeDirector"""
			return FakeDirector()

		def extract_info(self, url: str, download: bool = False) -> dict[str, Any]:
			"""Args: url は動画の URL。Returns: 固定の動画情報。Raises: FakeDownloadError"""
			calls.append(self.params)
			if "impersonate" not in self.params:
				raise FakeDownloadError("HTTP Error 403: Forbidden")
			return {"id": "vid", "title": "title", "url": "https://example.invalid/a?expire=1", "format_id": "251"}

	root = types.ModuleType("yt_dlp")
	root.__path__ = []
	root.YoutubeDL = YoutubeDL
	root.utils = types.SimpleNamespace(DownloadError=FakeDownloadError)
	root.version = types.SimpleNamespace(__version__="fake")
	monkeypatch.setitem(sys.modules, "yt_dlp", root)
	namespace = types.SimpleNamespace(YoutubeDL=YoutubeDL, calls=calls, YoutubeIE=None, EJSBaseJCP=None)
	if not internals:
		return namespace

	class YoutubeIE:
		"""
		YoutubeIE の代用。Premium の判定は常に False を返す。
		- STS は実物と同じく、インスタンスの記憶 (_load_player_data_from_cache) に無ければプレイヤーの JS を読んで求める。
			読んだ回数を player_js_loads に数える
		"""

		def __init__(self, is_authenticated: bool) -> None:
			"""Args: is_authenticated はログイン済みか"""
			self.is_authenticated = is_authenticated
			self.cache = FakeCache()
			self.player_js_loads = 0
			self._player_cache: dict[tuple[Any, ...], Any] = {}

		def _player_js_cache_key(self, player_url: str) -> str:
			"""Returns: URL の /s/player/<版>/ の版に -main を付けた鍵"""
			return player_url.split("/s/player/")[1].split("/")[0] + "-main"

		def _load_player_data_from_cache(self, name: str, player_url: str, *cache_keys: Any, use_disk_cache: bool = False) -> Any:
			"""Returns: インスタンスの記憶の値。無ければ None"""
			return self._player_cache.get((name, self._player_js_cache_key(player_url), *cache_keys))

		def _store_player_data_to_cache(
			self, data: Any, name: str, player_url: str, *cache_keys: Any, use_disk_cache: bool = False,
		) -> None:
			"""インスタンスの記憶に入れる (既にあれば変えない)"""
			self._player_cache.setdefault((name, self._player_js_cache_key(player_url), *cache_keys), data)

		def _extract_signature_timestamp(
			self, video_id: Any, player_url: str, ytcfg: Any = None, fatal: bool = False,
		) -> int | None:
			"""Returns: 記憶の STS。無ければプレイヤーの JS を読んだことにして属性 sts (既定 20419) を覚えて返す"""
			if sts := self._load_player_data_from_cache("sts", player_url):
				return sts
			self.player_js_loads += 1
			sts = getattr(self, "sts", 20419)
			self._store_player_data_to_cache(sts, "sts", player_url)
			return sts

		def initialize(self) -> None:
			"""初期化の代用 (何もしない)"""

		def _is_premium_subscriber(self, initial_data: Any) -> bool:
			"""Returns: 常に False"""
			return False

		def _configuration_arg(self, key: str, default: list[str]) -> list[str]:
			"""Returns: extractor_args の代わりに、属性 args の値 (無ければ default)"""
			return getattr(self, "args", {}).get(key, default)

		def _download_webpage(self, url: str, video_id: Any, note: Any = None, fatal: bool = True) -> str | None:
			"""
			iframe_api の取得の代用。呼ぶたびに downloads を 1 つ増やし、要求した URL を urls に入れる。
			Returns: 属性 iframe_api の値 (既定は版 abcd1234 を含む実物と同じ形の JS)。None なら取得の失敗
			"""
			self.downloads = getattr(self, "downloads", 0) + 1
			self.urls = [*getattr(self, "urls", []), url]
			return getattr(self, "iframe_api", "var scriptUrl = 'https:\\/\\/www.youtube.com\\/s\\/player\\/abcd1234\\/www-widgetapi.vflset\\/www-widgetapi.js';")

		def _extract_player_url(
			self, *ytcfgs: Any, raw: bool = False, client: Any = None, video_id: Any = None,
		) -> str | None:
			"""
			ytcfg の PLAYER_JS_URL からプレイヤーの URL を組み立てる代用。実物と同じく、種類を tv に置き換える。
			呼ぶたびに extracts に (client, video_id) を入れる。
			Returns: raw なら PLAYER_JS_URL そのもの、それ以外は https://www.youtube.com を付けて種類を置き換えた URL。
				どの ytcfg にも無ければ None
			"""
			self.extracts = [*getattr(self, "extracts", []), (client, video_id)]
			path = next((ytcfg.get("PLAYER_JS_URL") for ytcfg in ytcfgs if ytcfg.get("PLAYER_JS_URL")), None)
			if not path:
				return None
			if raw:
				return path
			return "https://www.youtube.com" + path.replace("player_ias.vflset/en_US/base.js", "tv-player-ias.vflset/tv-player-ias.js")

	class EJSBaseJCP:
		"""EJSBaseJCP の代用"""

		_CACHE_SECTION = "challenge-solver"
		_ENABLE_PREPROCESSED_PLAYER_CACHE = False

	modules = {
		"yt_dlp.extractor": {},
		"yt_dlp.extractor.youtube": {"YoutubeIE": YoutubeIE},
		"yt_dlp.extractor.youtube.jsc": {},
		"yt_dlp.extractor.youtube.jsc._builtin": {},
		"yt_dlp.extractor.youtube.jsc._builtin.ejs": {"EJSBaseJCP": EJSBaseJCP},
		"yt_dlp.networking": {"Request": FakeRequest},
		"yt_dlp.networking.impersonate": {"ImpersonateTarget": FakeImpersonateTarget},
		"yt_dlp.cookies": {"CookieLoadError": FakeCookieLoadError},
	}
	for name, attributes in modules.items():
		module = types.ModuleType(name)
		module.__path__ = []
		for key, value in attributes.items():
			setattr(module, key, value)
		monkeypatch.setitem(sys.modules, name, module)
	namespace.YoutubeIE = YoutubeIE
	namespace.EJSBaseJCP = EJSBaseJCP
	return namespace


@pytest.fixture
def deno_on_path(monkeypatch: pytest.MonkeyPatch) -> None:
	"""Deno が PATH にあるものとして扱い、常駐 Deno の登録まで進ませる"""
	monkeypatch.setattr(speedups.shutil, "which", lambda name: "C:/fake/deno.exe")


def wait_for(condition: Any, limit: float) -> None:
	"""
	条件が成り立つまで実時間で待つ。

	Args:
		condition: 引数の無い判定
		limit: 待つ上限秒数
	Raises:
		AssertionError: limit 秒以内に成り立たない場合
	"""
	deadline = time.monotonic() + limit
	while not condition():
		assert time.monotonic() < deadline, "待ち切れません"
		time.sleep(0.01)


class FakeCache:
	"""yt-dlp の Cache の代用。区分と鍵ごとに値を辞書に持つ。stores に書いた回数を数える"""

	def __init__(self) -> None:
		"""空のキャッシュを作る"""
		self.data: dict[tuple[str, str], Any] = {}
		self.stores = 0

	def load(self, section: str, key: str, default: Any = None, **kwargs: Any) -> Any:
		"""Returns: 覚えた値。無ければ default"""
		return self.data.get((section, key), default)

	def store(self, section: str, key: str, data: Any) -> None:
		"""値を覚える"""
		self.stores += 1
		self.data[(section, key)] = data


class FakeDirector:
	"""YoutubeDL の _request_director の代用。close の回数を数え、fail なら close で送出する"""

	def __init__(self, fail: bool = False) -> None:
		"""Args: fail は close で例外を送出するか"""
		self.closed = 0
		self.fail = fail

	def close(self) -> None:
		"""閉じた回数を数える。Raises: RuntimeError (fail のとき)"""
		self.closed += 1
		if self.fail:
			raise RuntimeError("close failed")


class WorkerProcess:
	"""子プロセスとして起動したワーカーへ要求を送る補助"""

	def __init__(self, cachedir: Path, extra_args: list[str] | None = None) -> None:
		"""Args: cachedir は --cachedir に渡すパス、extra_args は後ろに足す引数"""
		self.call_log = cachedir / "extract_calls.log"
		self.params_log = cachedir / "extract_params.log"
		env = {
			**os.environ, "PYTHONPATH": str(STUB), "PYTHONUTF8": "1",
			"STUB_CALL_LOG": str(self.call_log), "STUB_PARAMS_LOG": str(self.params_log),
		}
		self.proc = subprocess.Popen(
			[sys.executable, str(ROOT / "worker.py"), "--cachedir", str(cachedir), *(extra_args or [])],
			stdin=subprocess.PIPE,
			stdout=subprocess.PIPE,
			stderr=subprocess.PIPE,
			env=env,
			cwd=ROOT,
		)

	def read_line(self) -> dict:
		"""
		標準出力から応答を 1 行読む。READ_TIMEOUT_SECS を過ぎたらプロセスを落として読みを終わらせる。

		Returns:
			応答の辞書
		Raises:
			AssertionError: 時間切れ、または応答が JSON でない場合
		"""
		assert self.proc.stdout is not None
		timed_out = threading.Event()

		def expire() -> None:
			"""時間切れの印を付け、readline が EOF で戻るようプロセスを落とす"""
			timed_out.set()
			self.proc.kill()

		timer = threading.Timer(READ_TIMEOUT_SECS, expire)
		timer.start()
		try:
			line = self.proc.stdout.readline()
		finally:
			timer.cancel()
		assert not timed_out.is_set(), f"ワーカーの応答が {READ_TIMEOUT_SECS} 秒以内に返りません"
		assert line.endswith(b"\n"), line
		return json.loads(line.decode("utf-8"))

	def send_raw(self, data: bytes) -> dict:
		"""
		生のバイト列を 1 行送り、応答を 1 行読む。

		Args:
			data: 改行を含まない送信内容
		Returns:
			応答の辞書
		Raises:
			AssertionError: 時間切れ、または応答が JSON でない場合
		"""
		assert self.proc.stdin is not None
		self.proc.stdin.write(data + b"\n")
		self.proc.stdin.flush()
		return self.read_line()

	def calls(self) -> list[str]:
		"""Returns: スタブの extract_info が受け取った URL の一覧"""
		if not self.call_log.exists():
			return []
		return self.call_log.read_text(encoding="utf-8").splitlines()

	def params(self) -> list[dict]:
		"""Returns: スタブの extract_info の呼び出しごとの URL と process"""
		if not self.params_log.exists():
			return []
		return [json.loads(line) for line in self.params_log.read_text(encoding="utf-8").splitlines()]

	def call(self, request: dict) -> dict:
		"""Args: request は要求の辞書。Returns: 応答の辞書"""
		return self.send_raw(json.dumps(request, ensure_ascii=False).encode("utf-8"))


@pytest.fixture
def worker(tmp_path):
	"""ワーカーを起動し、試験後に必ず終了させる"""
	instance = WorkerProcess(tmp_path)
	yield instance
	if instance.proc.poll() is None:
		instance.proc.kill()
	instance.proc.wait(timeout=10)
	for stream in (instance.proc.stdin, instance.proc.stdout, instance.proc.stderr):
		if stream:
			stream.close()
