"""
高速化 (speedups.py) の試験。
- yt-dlp の内部 API は sys.modules に置いた偽のモジュールで差し替え、同じプロセスの中で試す
- 実行: uv run --directory worker pytest tests/test_speedups.py
"""
import os
import sys
import time
import types
from typing import Any

import speedups
from conftest import FakeRequest, install_fake_yt_dlp


def test_missing_internal_api_returns_false_and_does_not_raise(monkeypatch, deno_on_path):
	"""yt-dlp の内部 API が無ければ各機能が False になり、例外を出さない"""
	install_fake_yt_dlp(monkeypatch, internals=False)
	config = speedups.SpeedupConfig(cookies="firefox", premium="yes")
	applied = speedups.apply(config)
	assert applied == {
		"player_cache": False, "premium_pin": False, "player_url_memory": False, "sts_memory": False, "resident_jsc": False,
	}
	# 固定に失敗したら initial_data を省かない (省くと Premium の高音質を選ばなくなる)
	args = speedups.stream_options(config, applied)["extractor_args"]["youtube"]
	assert "initial_data" not in args["player_skip"]


def test_each_speedup_failure_is_independent(monkeypatch, deno_on_path, tmp_path):
	"""1 つの機能の失敗が他の機能の適用を止めない"""
	fake = install_fake_yt_dlp(monkeypatch)

	class BrokenMeta(type):
		"""属性の書き換えで想定外の例外を出すメタクラス"""

		def __setattr__(cls, name: str, value: Any) -> None:
			"""Raises: RuntimeError を常に送出する"""
			raise RuntimeError("broken")

	class BrokenEJSBaseJCP(metaclass=BrokenMeta):
		"""プレイヤーキャッシュの有効化で例外を出す EJSBaseJCP"""

		_CACHE_SECTION = "challenge-solver"
		_ENABLE_PREPROCESSED_PLAYER_CACHE = False

	monkeypatch.setattr(sys.modules["yt_dlp.extractor.youtube.jsc._builtin.ejs"], "EJSBaseJCP", BrokenEJSBaseJCP)
	applied = speedups.apply(speedups.SpeedupConfig(cookies="firefox", premium="yes"))
	# プレイヤーキャッシュの例外と常駐 Deno の import の失敗が、Premium の固定を止めない
	assert applied == {
		"player_cache": False, "premium_pin": True, "player_url_memory": True, "sts_memory": True, "resident_jsc": False,
	}
	assert fake.YoutubeIE(is_authenticated=True)._is_premium_subscriber(None) is True

	# 起動時の準備も個別に失敗する。接続の失敗が古いプレイヤーキャッシュの掃除を止めない
	monkeypatch.setattr(sys.modules["yt_dlp.extractor.youtube.jsc._builtin.ejs"], "EJSBaseJCP", fake.EJSBaseJCP)
	cache_dir = tmp_path / "challenge-solver"
	cache_dir.mkdir()
	now = time.time()
	for age in range(4):
		path = cache_dir / f"player,3Ahttps,3A,2F,2Fv{age}.json"
		path.write_text("{}", encoding="utf-8")
		os.utime(path, (now - age * 60, now - age * 60))
	other = cache_dir / "lib.json"
	other.write_text("{}", encoding="utf-8")

	class OfflineYoutubeDL:
		"""接続に失敗し、Cookie の読み込みに成功する YoutubeDL の代用"""

		cookiejar = object()
		cache = types.SimpleNamespace(_get_root_dir=lambda: str(tmp_path))

		def urlopen(self, request: FakeRequest) -> Any:
			"""Raises: OSError を常に送出する"""
			raise OSError("offline")

	ydl = OfflineYoutubeDL()
	warmed = speedups.warm_up(ydl, ydl, speedups.SpeedupConfig(cookies="firefox", premium="yes"), applied)
	assert warmed == {
		"connection_warmup": False, "player_cache_prune": True, "resident_jsc_warmup": False, "sts_warmup": False,
	}
	remaining = sorted(path.name for path in cache_dir.iterdir())
	assert remaining == ["lib.json", "player,3Ahttps,3A,2F,2Fv0.json", "player,3Ahttps,3A,2F,2Fv1.json"]


def test_premium_pin_is_skipped_on_auto(monkeypatch, deno_on_path):
	"""auto では Premium の判定を固定せず、初期データの取得も省かない"""
	fake = install_fake_yt_dlp(monkeypatch)
	original = fake.YoutubeIE._is_premium_subscriber
	auto = speedups.SpeedupConfig(cookies="firefox", premium="auto")
	applied = speedups.apply(auto)
	assert applied["premium_pin"] is False
	assert fake.YoutubeIE._is_premium_subscriber is original
	assert speedups.stream_options(auto, applied)["extractor_args"]["youtube"] == {
		"player_client": ["web_music"],
		"player_skip": ["webpage", "configs"],
	}

	pinned = speedups.SpeedupConfig(cookies="firefox", premium="no")
	applied = speedups.apply(pinned)
	assert applied["premium_pin"] is True
	assert fake.YoutubeIE(is_authenticated=True)._is_premium_subscriber({"x": 1}) is False
	assert speedups.stream_options(pinned, applied)["extractor_args"]["youtube"]["player_skip"] == [
		"webpage", "configs", "initial_data",
	]


def test_premium_pin_accepts_any_arguments(monkeypatch, deno_on_path):
	"""固定した判定は引数の数と名前によらず同じ結果を返す (yt-dlp の引数の変更で TypeError にしない)"""
	fake = install_fake_yt_dlp(monkeypatch)
	speedups.apply(speedups.SpeedupConfig(cookies="firefox", premium="yes"))
	ie = fake.YoutubeIE(is_authenticated=True)
	assert ie._is_premium_subscriber() is True
	assert ie._is_premium_subscriber({"x": 1}) is True
	assert ie._is_premium_subscriber({"x": 1}, "extra", initial_data=None, webpage="") is True
	# ログインしていなければ yes でも Premium として扱わない
	assert fake.YoutubeIE(is_authenticated=False)._is_premium_subscriber(initial_data={}) is False


def test_cookie_dependent_client_is_used_only_with_cookies(monkeypatch, deno_on_path):
	"""Cookie が無ければ web_music と player_skip を使わない"""
	install_fake_yt_dlp(monkeypatch)
	config = speedups.SpeedupConfig(cookies=None, premium="yes")
	applied = speedups.apply(config)
	# web_music と player_skip はログイン Cookie が前提のため、Cookie が無ければ何も足さない
	assert speedups.stream_options(config, applied) == {}


def test_connection_targets_warm_searcher_right_after_stream() -> None:
	"""検索用は解決用の次に温める。www のホストだけを温め、渡さなければ並びに入れない"""
	stream, flat, searcher, pinned = object(), object(), object(), object()
	targets = speedups.connection_targets(stream, flat, True, [pinned], searcher)
	assert [ydl for ydl, _ in targets] == [stream, searcher, flat, pinned]
	assert targets[1][1] == (speedups.WARMUP_URL,)
	assert [ydl for ydl, _ in speedups.connection_targets(stream, flat, False)] == [stream, flat]


IFRAME_PATH = "/s/player/abcd1234/player_ias.vflset/en_US/base.js"
TV_URL = "https://www.youtube.com/s/player/abcd1234/tv-player-ias.vflset/tv-player-ias.js"


def test_missing_player_url_is_supplied_from_iframe_api(monkeypatch, deno_on_path):
	"""
	ytcfg にプレイヤーの URL が無いとき (player_skip で webpage と configs を省いた解決用) は、iframe_api の版で補う。
	補う URL は yt-dlp の元の処理に組み立てさせ (種類の置き換え、raw)、ytcfg に URL があれば iframe_api を取らない
	"""
	fake = install_fake_yt_dlp(monkeypatch)
	monkeypatch.setattr(speedups, "PLAYER_URLS", speedups.PlayerUrlMemory(600.0))
	assert speedups.apply(speedups.SpeedupConfig(cookies=None, premium="auto"))["player_url_memory"] is True
	ie = fake.YoutubeIE(True)
	assert fake.YoutubeIE._extract_player_url(ie, {}, {}, client="web_music", video_id="v1") == TV_URL
	assert ie.urls == [speedups.IFRAME_API_URL]
	# 補った URL も、クライアントと動画 ID を付けて元の処理が組み立てる
	assert ie.extracts == [("web_music", "v1"), ("web_music", "v1")]
	# raw (STS を固定するクライアント) は道筋のまま返す
	assert fake.YoutubeIE._extract_player_url(ie, {}, {}, raw=True) == IFRAME_PATH
	# ytcfg に URL があればそれを使い、iframe_api は取らない
	own = {"PLAYER_JS_URL": "/s/player/ffff0000/player_ias.vflset/en_US/base.js"}
	assert "ffff0000" in fake.YoutubeIE._extract_player_url(ie, own, {}, client="web")
	assert ie.downloads == 1
	# 取れなければ補わない
	failed = fake.YoutubeIE(True)
	failed.iframe_api = None
	speedups.forget_player_url()
	assert fake.YoutubeIE._extract_player_url(failed, {}, {}) is None
	# 版の見つからない応答も補わない
	broken = fake.YoutubeIE(True)
	broken.iframe_api = "var x = 1;"
	assert fake.YoutubeIE._extract_player_url(broken, {}, {}) is None


def test_player_url_is_remembered_until_ttl_or_forget(monkeypatch, deno_on_path):
	"""
	iframe_api の版は期限まで覚え、インスタンスをまたいで使う。取得の失敗 (None) は覚えず、forget で捨てる。
	期限切れの URL はそのまま返して取り直しの印を付け、上限 (stale_limit) を過ぎたら捨てて取り直す
	"""
	fake = install_fake_yt_dlp(monkeypatch)
	clock = [0.0]
	monkeypatch.setattr(
		speedups, "PLAYER_URLS", speedups.PlayerUrlMemory(10.0, clock=lambda: clock[0], stale_limit=100.0),
	)
	speedups.apply(speedups.SpeedupConfig(cookies=None, premium="auto"))
	ie = fake.YoutubeIE(True)
	first = fake.YoutubeIE._extract_player_url(ie, {}, {})
	assert fake.YoutubeIE._extract_player_url(ie, {}, {}) == first
	assert ie.downloads == 1
	# 別のインスタンス (形式の固定、予備設定) も覚えた版を使う。種類の置き換えはインスタンスの設定に任せる
	other = fake.YoutubeIE(True)
	assert fake.YoutubeIE._extract_player_url(other, {}, {}) == first
	assert getattr(other, "downloads", 0) == 0
	# 期限を過ぎても、その要求では取らずにそのまま返し、取り直しの印を付ける
	assert speedups.player_url_refresh_due() is False
	clock[0] += 10.0
	assert fake.YoutubeIE._extract_player_url(ie, {}, {}) == first
	assert ie.downloads == 1
	assert speedups.player_url_refresh_due() is True
	# 上限を過ぎた URL は捨て、その要求の中で取り直す
	clock[0] += 100.0
	fake.YoutubeIE._extract_player_url(ie, {}, {})
	assert ie.downloads == 2
	speedups.forget_player_url()
	assert speedups.player_url_refresh_due() is False
	fake.YoutubeIE._extract_player_url(ie, {}, {})
	assert ie.downloads == 3
	# None (取得の失敗) は覚えない
	speedups.forget_player_url()
	failed = fake.YoutubeIE(True)
	failed.iframe_api = None
	assert fake.YoutubeIE._extract_player_url(failed, {}, {}) is None
	assert fake.YoutubeIE._extract_player_url(failed, {}, {}) is None
	assert failed.downloads == 2


# 版の替わった iframe_api の応答
CHANGED_IFRAME_API = "'https:\\/\\/www.youtube.com\\/s\\/player\\/ffff0000\\/www-widgetapi.vflset\\/www-widgetapi.js'"


def fake_ydl(ie: Any) -> types.SimpleNamespace:
	"""
	get_info_extractor で ie を返す YoutubeDL の代用を作る。

	Args:
		ie: 返す extractor
	Returns:
		get_info_extractor を持つ名前空間
	"""
	return types.SimpleNamespace(get_info_extractor=lambda key: ie)


def test_stale_player_url_is_refreshed_after_the_response(monkeypatch, deno_on_path):
	"""期限切れのまま使った URL は refresh_player_url で取り直す。版が替われば STS も求め、印の無いときは通信しない"""
	fake = install_fake_yt_dlp(monkeypatch)
	clock = [0.0]
	monkeypatch.setattr(speedups, "PLAYER_URLS", speedups.PlayerUrlMemory(10.0, clock=lambda: clock[0]))
	monkeypatch.setattr(speedups, "STS_VALUES", speedups.StsMemory())
	speedups.apply(speedups.SpeedupConfig(cookies=None, premium="auto"))
	ie = fake.YoutubeIE(True)
	ydl = fake_ydl(ie)
	# 覚えていなければ、温め (include_missing) のときだけ取る。新しく覚えた版の STS も求める
	assert speedups.refresh_player_url(ydl) == "fresh"
	assert speedups.refresh_player_url(ydl, include_missing=True) == "changed"
	assert ie.downloads == 1
	assert ie.player_js_loads == 1
	assert speedups.refresh_player_url(ydl, include_missing=True) == "fresh"
	assert ie.downloads == 1
	# 期限切れを使うと印が付き、取り直すと印が外れる。版が同じなら STS は求めない
	clock[0] += 10.0
	fake.YoutubeIE._extract_player_url(ie, {}, {})
	assert speedups.refresh_player_url(ydl) == "kept"
	assert ie.downloads == 2
	assert speedups.player_url_refresh_due() is False
	assert ie.player_js_loads == 1
	# 版が替わっていたら新しい URL を覚え、STS も求めておく
	clock[0] += 10.0
	fake.YoutubeIE._extract_player_url(ie, {}, {})
	ie.iframe_api = CHANGED_IFRAME_API
	assert speedups.refresh_player_url(ydl) == "changed"
	changed = "https://www.youtube.com/s/player/ffff0000/tv-player-ias.vflset/tv-player-ias.js"
	assert fake.YoutubeIE._extract_player_url(ie, {}, {}) == changed
	assert ie.player_js_loads == 2
	# 取れなければ覚えた URL を残す
	clock[0] += 10.0
	fake.YoutubeIE._extract_player_url(ie, {}, {})
	ie.iframe_api = None
	assert speedups.refresh_player_url(ydl) == "failed"
	assert fake.YoutubeIE._extract_player_url(ie, {}, {}) == changed


def test_signature_timestamp_is_shared_across_instances_and_disk(monkeypatch, deno_on_path):
	"""STS は一度求めたらプロセス全体とディスクに覚え、別のインスタンスや新しいプロセスでプレイヤーの JS を取らない"""
	fake = install_fake_yt_dlp(monkeypatch)
	monkeypatch.setattr(speedups, "STS_VALUES", speedups.StsMemory())
	assert speedups.apply(speedups.SpeedupConfig(cookies=None, premium="auto"))["sts_memory"] is True
	player_url = "https://www.youtube.com/s/player/abcd1234/base.js"
	first = fake.YoutubeIE(True)
	assert first._extract_signature_timestamp("v1", player_url) == 20419
	assert first.player_js_loads == 1
	assert first.cache.data == {(speedups.STS_CACHE_SECTION, "abcd1234-main"): 20419}
	# 同じプロセスの別のインスタンス (形式の固定、予備設定) は取らない
	second = fake.YoutubeIE(True)
	assert second._extract_signature_timestamp("v2", player_url) == 20419
	assert second.player_js_loads == 0
	assert second.cache.stores == 0
	# 新しいプロセス (プロセス全体の記憶が空) でも、ディスクに覚えていれば取らない
	speedups.STS_VALUES.clear()
	third = fake.YoutubeIE(True)
	third.cache = first.cache
	assert third._extract_signature_timestamp("v3", player_url) == 20419
	assert third.player_js_loads == 0
	# ディスクの壊れた値は使わず、プレイヤーの JS から求め直す
	speedups.STS_VALUES.clear()
	broken = fake.YoutubeIE(True)
	broken.cache.data[(speedups.STS_CACHE_SECTION, "abcd1234-main")] = "x"
	broken.sts = 20420
	assert broken._extract_signature_timestamp("v4", player_url) == 20420
	assert broken.player_js_loads == 1
	# 版の違うプレイヤーは別に求める
	assert second._extract_signature_timestamp("v5", "https://www.youtube.com/s/player/ffff0000/base.js") == 20419
	assert second.player_js_loads == 1
	# STS 以外の記憶は今までどおり (プロセス全体の記憶もディスクも使わない)
	assert first._load_player_data_from_cache("sig", player_url) is None
	first._store_player_data_to_cache("x", "sig", player_url)
	assert (speedups.STS_CACHE_SECTION, "abcd1234-main") in first.cache.data and len(first.cache.data) == 1


def test_warm_up_fills_the_signature_timestamp(monkeypatch, deno_on_path):
	"""起動時の準備で、今のプレイヤーの STS を求めておく (最初の解決でプレイヤーの JS を取らない)"""
	fake = install_fake_yt_dlp(monkeypatch)
	monkeypatch.setattr(speedups, "STS_VALUES", speedups.StsMemory())
	monkeypatch.setattr(speedups, "PLAYER_URLS", speedups.PlayerUrlMemory(600.0))
	applied = speedups.apply(speedups.SpeedupConfig(cookies=None, premium="auto"))
	ie = fake.YoutubeIE(True)
	assert speedups._warm_up_signature_timestamp(fake_ydl(ie), applied) is True
	assert ie.player_js_loads == 1
	# 同じプロセスの解決用の別のインスタンスは、iframe_api もプレイヤーの JS も取らずに STS を得る
	pinned = fake.YoutubeIE(True)
	player_url = fake.YoutubeIE._extract_player_url(pinned, {}, {})
	assert player_url == TV_URL
	assert pinned._extract_signature_timestamp("v1", player_url) == 20419
	assert pinned.player_js_loads == 0
	assert getattr(pinned, "downloads", 0) == 0
	# STS の記憶を差し替えていなければ何もしない
	assert speedups._warm_up_signature_timestamp(fake_ydl(ie), {**applied, "sts_memory": False}) is False


def test_current_player_url_needs_the_supply(monkeypatch, deno_on_path):
	"""補いを差し替えていなければ (yt-dlp の内部構成の変化)、今のプレイヤーの URL を求めず、取り直しもしない"""
	fake = install_fake_yt_dlp(monkeypatch)
	monkeypatch.setattr(speedups, "_original_extract_player_url", None)
	monkeypatch.setattr(speedups, "PLAYER_URLS", speedups.PlayerUrlMemory(600.0))
	ie = fake.YoutubeIE(True)
	assert speedups.current_player_url(ie) is None
	assert speedups.player_url_missing() is False
	assert speedups.refresh_player_url(fake_ydl(ie), include_missing=True) == "unsupported"
	assert getattr(ie, "downloads", 0) == 0


def test_changed_player_is_prepared_before_it_is_remembered(monkeypatch, deno_on_path):
	"""版が替わったら、STS を求めて常駐 Deno に読み込ませてから新しい URL を覚える。その間の解決は古い URL を使う"""
	fake = install_fake_yt_dlp(monkeypatch)
	clock = [0.0]
	monkeypatch.setattr(speedups, "PLAYER_URLS", speedups.PlayerUrlMemory(10.0, clock=lambda: clock[0]))
	monkeypatch.setattr(speedups, "STS_VALUES", speedups.StsMemory())
	speedups.apply(speedups.SpeedupConfig(cookies=None, premium="auto"))
	ie = fake.YoutubeIE(True)
	ydl = fake_ydl(ie)
	resolving = fake.YoutubeIE(True)
	old = fake.YoutubeIE._extract_player_url(resolving, {}, {})
	changed = "https://www.youtube.com/s/player/ffff0000/tv-player-ias.vflset/tv-player-ias.js"
	steps: list[tuple[str, str]] = []
	original_sts = ie._extract_signature_timestamp

	def sts(video_id: Any, player_url: str, ytcfg: Any = None, fatal: bool = False) -> int | None:
		"""STS を求めた URL と、そのとき解決が使う URL を記録する"""
		steps.append(("sts " + player_url, fake.YoutubeIE._extract_player_url(resolving, {}, {})))
		return original_sts(video_id, player_url, ytcfg, fatal)

	def preload(ydl: Any, player_url: str, timeout: float) -> bool:
		"""読み込ませた URL と、そのとき解決が使う URL を記録する"""
		steps.append(("deno " + player_url, fake.YoutubeIE._extract_player_url(resolving, {}, {})))
		return True

	ie._extract_signature_timestamp = sts
	monkeypatch.setitem(sys.modules, "resident_jsc", types.SimpleNamespace(preload=preload))
	clock[0] += 10.0
	# 版が同じなら準備しない
	assert speedups.refresh_player_url(ydl) == "kept"
	assert steps == []
	clock[0] += 10.0
	fake.YoutubeIE._extract_player_url(resolving, {}, {})
	ie.iframe_api = CHANGED_IFRAME_API
	assert speedups.refresh_player_url(ydl) == "changed"
	assert steps == [("sts " + changed, old), ("deno " + changed, old)]
	assert fake.YoutubeIE._extract_player_url(resolving, {}, {}) == changed
	# 覚えた後の解決は、プレイヤーの JS を取らずに STS を得る
	assert resolving._extract_signature_timestamp("v1", changed) == 20419
	assert resolving.player_js_loads == 0


def test_changed_player_is_remembered_even_if_the_preparation_fails(monkeypatch, deno_on_path):
	"""STS を求められなくても、新しい URL は覚える (次の解決が求め直す)"""
	fake = install_fake_yt_dlp(monkeypatch)
	clock = [0.0]
	monkeypatch.setattr(speedups, "PLAYER_URLS", speedups.PlayerUrlMemory(10.0, clock=lambda: clock[0]))
	monkeypatch.setattr(speedups, "STS_VALUES", speedups.StsMemory())
	speedups.apply(speedups.SpeedupConfig(cookies=None, premium="auto"))
	ie = fake.YoutubeIE(True)
	fake.YoutubeIE._extract_player_url(ie, {}, {})

	def broken(*args: Any, **kwargs: Any) -> int | None:
		"""Raises: RuntimeError"""
		raise RuntimeError("offline")

	ie._extract_signature_timestamp = broken
	clock[0] += 10.0
	ie.iframe_api = CHANGED_IFRAME_API
	assert speedups.refresh_player_url(fake_ydl(ie)) == "changed"
	assert "ffff0000" in fake.YoutubeIE._extract_player_url(ie, {}, {})


def test_player_url_missing_and_refresh_without_sts(monkeypatch, deno_on_path):
	"""覚えているかは、通信せず、取り直しの印も付けずに判定する。STS を求めない取り直しは、版が替わってもプレイヤーの JS を取らない"""
	fake = install_fake_yt_dlp(monkeypatch)
	clock = [0.0]
	monkeypatch.setattr(speedups, "PLAYER_URLS", speedups.PlayerUrlMemory(10.0, clock=lambda: clock[0]))
	monkeypatch.setattr(speedups, "STS_VALUES", speedups.StsMemory())
	speedups.apply(speedups.SpeedupConfig(cookies=None, premium="auto"))
	ie = fake.YoutubeIE(True)
	ydl = fake_ydl(ie)
	assert speedups.player_url_missing() is True
	assert speedups.refresh_player_url(ydl, include_missing=True, with_sts=False) == "changed"
	assert ie.player_js_loads == 0
	assert speedups.player_url_missing() is False
	# 期限を過ぎただけなら、覚えているものとして扱う (次の解決がそのまま使う)。取り直しの印も付けない
	clock[0] += 10.0
	assert speedups.player_url_missing() is False
	assert speedups.player_url_refresh_due() is False
	# 使ってよい上限を過ぎたら、覚えていないものとして扱う
	clock[0] += speedups.PLAYER_URL_STALE_LIMIT_SECONDS
	assert speedups.player_url_missing() is True
	assert ie.downloads == 1
