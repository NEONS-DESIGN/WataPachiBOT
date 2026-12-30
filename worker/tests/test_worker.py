"""
ワーカーの試験。
- 要求と応答の試験は、スタブの yt_dlp を PYTHONPATH の先頭に置き、実プロセスとして起動する
- 接続の張り直し、放置の後の温め直し、一覧の読み方などは、偽の yt_dlp を sys.modules に置き、同じプロセスの中で試す
- ネットワークには触れない
- 実行: uv run --directory worker pytest
"""
import functools
import json
import os
import threading
import types
from pathlib import Path
from typing import Any

import pytest

import request_budget
import speedups
from conftest import READ_TIMEOUT_SECS, FakeDirector, FakeRequest, WorkerProcess, install_fake_yt_dlp, wait_for
from protocol import (
	COOKIE_FAILURE_INVALID, COOKIE_FAILURE_JS_CHALLENGE, ERROR_CODES, OPS, UnsupportedUrlError, classify_error,
	cookie_failure, is_bot_check, is_drm_protected, is_soundcloud_url, mask_soundcloud_text, soundcloud_log_label,
	validate_url,
)
from worker import DEFAULT_PLAYLIST_LIMIT, StderrLogger, first_mix_video_id, mix_playlist_id

ROOT = Path(__file__).resolve().parent.parent
PROTOCOL_JSON = ROOT.parent / "protocol" / "worker-protocol.json"


def test_ping_returns_pid(worker):
	response = worker.call({"id": 1, "op": "ping"})
	assert response["id"] == 1 and response["ok"] is True
	# Windows の venv はランチャー経由で起動するため Popen の pid とは一致しない
	pid = response["result"]["pid"]
	assert isinstance(pid, int) and pid > 0 and pid != os.getpid()


def test_warm_answers_through_the_protocol(worker):
	"""温め (warm) は起動した直後でも成功の応答を返し、続く要求も読める"""
	response = worker.call({"id": 1, "op": "warm"})
	assert response["id"] == 1 and response["ok"] is True
	assert response["result"]["reconnected"] is False
	assert worker.call({"id": 2, "op": "ping"})["ok"] is True


def test_stray_stdout_does_not_break_protocol(worker):
	response = worker.call({"id": 2, "op": "resolve", "url": "https://www.youtube.com/stray"})
	assert response["ok"] is True
	# 続けて ping しても全行が JSON のまま読める
	assert worker.call({"id": 3, "op": "ping"})["ok"] is True


def test_title_with_newline_and_emoji_stays_on_one_line(worker):
	response = worker.call({"id": 1, "op": "resolve", "url": "https://www.youtube.com/newline"})
	assert response["result"]["title"] == "line1\nline2 \U0001F3B5"


def test_invalid_json_returns_internal_error_and_continues(worker):
	response = worker.send_raw(b"{not json")
	assert response["ok"] is False and response["error"]["code"] == "internal"
	assert response["id"] is None
	assert worker.call({"id": 5, "op": "ping"})["ok"] is True


def test_unknown_op_returns_internal_error(worker):
	response = worker.call({"id": 7, "op": "pollute"})
	assert response["id"] == 7
	assert response["ok"] is False and response["error"]["code"] == "internal"


def test_format_id_is_applied(worker):
	default = worker.call({"id": 1, "op": "resolve", "url": "https://www.youtube.com/v", "format_id": None})
	assert default["result"]["format_id"] == "bestaudio[acodec=opus]/bestaudio/best"
	assert default["result"]["is_live"] is False
	assert default["result"]["expires_at"] == 1793000000
	pinned = worker.call({"id": 2, "op": "resolve", "url": "https://www.youtube.com/v", "format_id": "140"})
	assert pinned["result"]["format_id"] == "140"
	live = worker.call({"id": 3, "op": "resolve", "url": "https://www.youtube.com/live"})
	assert live["result"]["is_live"] is True


def test_filesize_is_exact_or_none(worker):
	exact = worker.call({"id": 1, "op": "resolve", "url": "https://www.youtube.com/v"})
	assert exact["result"]["filesize"] == 3946490
	# 概算しか無いときは概算を返さない
	approx = worker.call({"id": 2, "op": "resolve", "url": "https://www.youtube.com/approx"})
	assert approx["result"]["filesize"] is None


def test_flat_playlist_and_search_apply_limit(worker):
	listed = worker.call({"id": 1, "op": "flat_playlist", "url": "https://www.youtube.com/playlist", "limit": 2})
	assert [e["id"] for e in listed["result"]["entries"]] == ["a", "b"]
	# 持ち時間で途中までにしていない一覧は truncated が False
	assert listed["result"]["truncated"] is False
	found = worker.call({"id": 2, "op": "search", "query": "q", "limit": 1})
	assert [e["id"] for e in found["result"]["entries"]] == ["a"]


def test_flat_extraction_fetches_only_the_limit(worker):
	# 上限の件数までのページだけを取る (全ページを取ってから切り詰めない)。
	# yt-dlp には一覧を処理させず (process=False)、ワーカーが要素を上限まで読む
	listed = worker.call({"id": 1, "op": "flat_playlist", "url": "https://www.youtube.com/playlist?list=x", "limit": 2})
	found = worker.call({"id": 2, "op": "search", "query": "q", "limit": 1})
	full = worker.call({"id": 3, "op": "flat_playlist", "url": "https://www.youtube.com/playlist?list=y"})
	assert [len(r["result"]["entries"]) for r in (listed, found, full)] == [2, 1, 3]
	assert len(worker.params()) == 3
	assert all(entry["process"] is False for entry in worker.params())
	assert DEFAULT_PLAYLIST_LIMIT > 3


def test_download_error_is_classified(worker):
	response = worker.call({"id": 1, "op": "resolve", "url": "https://www.youtube.com/error:Private%20video"})
	assert response["ok"] is False and response["error"]["code"] == "private"


def test_accepts_request_budget(tmp_path):
	# Rust 側のプールが足す引数を受け付け、持ち時間の中の要求は通常どおり処理する
	instance = WorkerProcess(tmp_path, ["--request-budget-secs", "28"])
	try:
		assert instance.call({"id": 1, "op": "ping"})["ok"] is True
		assert instance.call({"id": 2, "op": "resolve", "url": "https://www.youtube.com/v"})["ok"] is True
	finally:
		instance.proc.kill()
		instance.proc.wait(timeout=10)
		for stream in (instance.proc.stdin, instance.proc.stdout, instance.proc.stderr):
			if stream:
				stream.close()


def test_exits_on_stdin_eof(worker):
	assert worker.call({"id": 1, "op": "ping"})["ok"] is True
	worker.proc.stdin.close()
	assert worker.proc.wait(timeout=10) == 0


@pytest.mark.parametrize(
	"message,code",
	[
		("Sign in to confirm your age", "age_restricted"),
		("Sign in to confirm you're not a bot", "rate_limited"),
		("HTTP Error 429: Too Many Requests", "rate_limited"),
		("This video is unavailable", "not_found"),
		("This video is not available", "not_found"),
		# 形式の指定に合う音声が無いのは動画の有無と関係が無い (予備設定で取り直す対象にする)
		("Requested format is not available. Use --list-formats for a list of available formats", "internal"),
		("Private video", "private"),
		("not available in your country", "geo_blocked"),
		# yt-dlp が YouTube の地域制限で送出する文言 (再生画面の文言そのまま)
		("ERROR: [youtube] abcdefghijk: The uploader has not made this video available in your country", "geo_blocked"),
		("This video is not available from your location due to geo restriction", "geo_blocked"),
		# YouTube のメンバー限定と公開前 (再生画面の文言そのまま)
		("ERROR: [youtube] abcdefghijk: Join this channel to get access to members-only content like this video, and other exclusive perks.", "paid"),
		("ERROR: [youtube] abcdefghijk: This live event will begin in 3 hours.", "upcoming"),
		("ERROR: [youtube] abcdefghijk: Premieres in 2 days", "upcoming"),
		("ERROR: [youtube] abcdefghijk: Premiere will begin shortly", "upcoming"),
		("boom", "internal"),
	],
)
def test_classify_error(message, code):
	assert classify_error(message) == code


@pytest.mark.parametrize(
	"message,expected",
	[
		("Sign in to confirm you're not a bot", True),
		("HTTP Error 429: Too Many Requests", False),
		("rate limit exceeded", False),
		("Private video", False),
	],
)
def test_is_bot_check(message, expected):
	# ボット判定は rate_limited に分類され、その中で "not a bot" の規則に当たるものだけ
	assert is_bot_check(message) is expected
	if expected:
		assert classify_error(message) == "rate_limited"


JS_WARNING = "[youtube] abcdefghijk: n challenge solving failed: Some formats may be missing."
SIG_WARNING = "[youtube] abcdefghijk: Signature solving failed: Some formats may be missing."
COOKIES_WARNING = "[youtube] The provided YouTube account cookies are no longer valid. They have likely been rotated"
FORMAT_ERROR = "ERROR: [youtube] abcdefghijk: Requested format is not available. Use --list-formats"


@pytest.mark.parametrize(
	"warnings,message,expected",
	[
		# 解読に失敗して音声の形式が取れなかった
		([JS_WARNING], FORMAT_ERROR, COOKIE_FAILURE_JS_CHALLENGE),
		([SIG_WARNING], FORMAT_ERROR, COOKIE_FAILURE_JS_CHALLENGE),
		# 解読の警告があっても、失敗の理由が形式でなければ Cookie 関連としない
		([JS_WARNING], "ERROR: Private video", None),
		# 解読の警告が無い形式の失敗 (形式の固定の取り直しなど) は Cookie 関連としない
		([], FORMAT_ERROR, None),
		# Cookie の失効の警告があれば、失敗の理由によらず Cookie 関連とする
		([COOKIES_WARNING], "Sign in to confirm your age", COOKIE_FAILURE_INVALID),
		([COOKIES_WARNING], "Sign in to confirm you're not a bot", COOKIE_FAILURE_INVALID),
		# ただし単なる回数制限では要求を増やさない
		([COOKIES_WARNING], "HTTP Error 429: Too Many Requests", None),
		# 正常なときにも出る警告は判定に使わない
		(["Unable to fetch GVS PO Token for web_music client: Missing required Data Sync ID"], FORMAT_ERROR, None),
	],
)
def test_cookie_failure(warnings, message, expected):
	assert cookie_failure(warnings, message) == expected


def test_logger_records_warnings_of_the_current_thread(capsys):
	logger = StderrLogger()
	with logger.recording() as warnings:
		logger.warning("a")
		# 打ち切られた予備設定のスレッドなど、別のスレッドの警告は記録しない
		other = threading.Thread(target=logger.warning, args=("b",))
		other.start()
		other.join()
		logger.info("i")
	logger.warning("c")
	assert warnings == ["a"]
	# 標準エラーへの出力は記録の有無によらず続ける
	err = capsys.readouterr().err
	assert "[warning] a" in err and "[warning] b" in err and "[warning] c" in err


DATA_SYNC_ID_WARNING = (
	"Unable to fetch GVS PO Token for web_music client: Missing required Data Sync ID for account. "
	'You may need to pass a Data Sync ID with --extractor-args "youtube:data_sync_id=XXX"'
)
POT_SKIPPED_WARNING = (
	"abcdefghijk: web_music client https formats require a GVS PO Token which was not provided. "
	"They will be skipped as they may yield HTTP Error 403."
)


def test_logger_suppresses_data_sync_id_warning(capsys):
	"""Data Sync ID の警告は標準エラーへ出さずに記録だけし、形式が外される PO Token の警告は出す"""
	logger = StderrLogger()
	with logger.recording() as warnings:
		logger.warning(DATA_SYNC_ID_WARNING)
		logger.warning(POT_SKIPPED_WARNING)
	assert warnings == [DATA_SYNC_ID_WARNING, POT_SKIPPED_WARNING]
	err = capsys.readouterr().err
	assert "Data Sync ID" not in err
	assert f"[warning] {POT_SKIPPED_WARNING}" in err


def test_protocol_constants_match_protocol_json():
	definition = json.loads(PROTOCOL_JSON.read_text(encoding="utf-8"))
	assert list(OPS) == definition["ops"]
	assert list(ERROR_CODES) == definition["error_codes"]


def test_surrogate_title_is_replaced_and_keeps_serving(worker):
	"""題名の単独のサロゲートは ? に置き換えて解決を成功させ、続く要求も受ける"""
	response = worker.call({"id": 1, "op": "resolve", "url": "https://www.youtube.com/surrogate"})
	assert response["id"] == 1
	assert response["ok"] is True
	assert response["result"]["title"] == "a?b"
	assert worker.call({"id": 2, "op": "ping"})["ok"] is True


def test_nan_in_result_returns_internal_error_and_keeps_serving(worker):
	# NaN は JSON の外の表記になり、Rust 側が応答を読めずにワーカーを再起動するため、失敗応答に置き換える
	response = worker.call({"id": 1, "op": "resolve", "url": "https://www.youtube.com/nan-duration"})
	assert response["id"] == 1
	assert response["ok"] is False and response["error"]["code"] == "internal"
	assert worker.call({"id": 2, "op": "ping"})["ok"] is True


def test_resolve_of_playlist_result_is_an_error(worker):
	response = worker.call({"id": 1, "op": "resolve", "url": "https://www.youtube.com/playlist?list=x"})
	assert response["ok"] is False and response["error"]["code"] == "internal"


@pytest.mark.parametrize(
	("url", "expected"),
	[
		("https://music.youtube.com/playlist?list=RDATgxd7XfodHlwZV9wbGF5bGlzdA", "RDATgxd7XfodHlwZV9wbGF5bGlzdA"),
		("https://www.youtube.com/playlist?list=RDCLAK5uy_abc&si=x", "RDCLAK5uy_abc"),
		("https://www.youtube.com/watch?list=RDabc", "RDabc"),
		# 動画 ID があれば yt-dlp が watch ページから取れるため置き換えない
		("https://www.youtube.com/watch?v=dQw4w9WgXcQ&list=RDabc", None),
		("https://www.youtube.com/playlist?list=PLabc", None),
		("https://www.youtube.com/playlist", None),
	],
)
def test_mix_playlist_id(url, expected):
	assert mix_playlist_id(url) == expected


def test_first_mix_video_id_skips_non_video_items():
	response = {"contents": {"twoColumnWatchNextResults": {"playlist": {"playlist": {"contents": [
		{"automixPreviewVideoRenderer": {}},
		{"playlistPanelVideoRenderer": {"videoId": "dQw4w9WgXcQ"}},
	]}}}}}
	assert first_mix_video_id(response) == "dQw4w9WgXcQ"


@pytest.mark.parametrize(
	"response",
	[
		{},
		{"contents": None},
		{"contents": {"twoColumnWatchNextResults": {"playlist": {"playlist": {"contents": []}}}}},
		{"contents": {"twoColumnWatchNextResults": {"playlist": {"playlist": {"contents": "x"}}}}},
		# 動画 ID の形でない値は URL に入れない
		{"contents": {"twoColumnWatchNextResults": {"playlist": {"playlist": {"contents": [
			{"playlistPanelVideoRenderer": {"videoId": "bad id&x=1"}},
		]}}}}},
	],
)
def test_first_mix_video_id_returns_none_for_unexpected_shapes(response):
	assert first_mix_video_id(response) is None


def test_flat_playlist_of_mix_uses_watch_url_with_first_video(worker):
	response = worker.call({
		"id": 1, "op": "flat_playlist", "url": "https://music.youtube.com/playlist?list=RDmix", "limit": 10,
	})
	assert response["ok"] is True
	assert [e["id"] for e in response["result"]["entries"]] == ["a", "b", "c"]
	assert worker.calls() == ["https://www.youtube.com/watch?v=seedvideo01&list=RDmix"]


@pytest.mark.parametrize("playlist_id", ["RDfail", "RDempty"])
def test_flat_playlist_of_mix_falls_back_to_original_url(worker, playlist_id):
	# 先頭の曲を求められなければ、元の URL のまま yt-dlp に渡す (yt-dlp 本来のエラーになる)
	url = f"https://www.youtube.com/playlist?list={playlist_id}"
	response = worker.call({"id": 1, "op": "flat_playlist", "url": url, "limit": 10})
	assert response["ok"] is True
	assert worker.calls() == [url]


def test_flat_playlist_of_normal_list_is_not_rewritten(worker):
	url = "https://www.youtube.com/playlist?list=PLabc"
	worker.call({"id": 1, "op": "flat_playlist", "url": url, "limit": 10})
	assert worker.calls() == [url]


def test_large_response_is_written_completely(worker):
	response = worker.call({"id": 1, "op": "resolve", "url": "https://www.youtube.com/big"})
	assert response["ok"] is True and len(response["result"]["title"]) == 500_000


REJECTED_URLS = [
	"http://169.254.169.254/",
	"https://youtube.com.evil.example/watch?v=x",
	"https://evil.example/?u=youtube.com",
	"file:///c:/x",
	"https://youtube.com@evil.example/",
	"https://user:pw@www.youtube.com/watch?v=x",
	"https://www.youtube.com:8443/watch?v=x",
	"ftp://www.youtube.com/watch?v=x",
	"//www.youtube.com/watch?v=x",
	"www.youtube.com/watch?v=x",
	"",
]
ALLOWED_HOSTS = ["youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com", "youtu.be", "WWW.YouTube.com"]


@pytest.mark.parametrize("url", REJECTED_URLS)
def test_rejected_urls_never_reach_extract_info(worker, url):
	# スタブは extract_info に入ると "stray" を標準出力へ書く。拒否なら "error:" の分岐にも入らない
	for op in ("resolve", "flat_playlist"):
		response = worker.call({"id": 1, "op": op, "url": url})
		assert response["ok"] is False and response["error"]["code"] == "unsupported_url", (op, url)
	assert worker.calls() == []


def test_extract_info_is_called_for_allowed_url(worker):
	worker.call({"id": 1, "op": "resolve", "url": "https://youtu.be/x"})
	assert worker.calls() == ["https://youtu.be/x"]


@pytest.mark.parametrize("host", ALLOWED_HOSTS)
def test_allowed_hosts_pass(worker, host):
	for scheme in ("https", "http"):
		assert worker.call({"id": 1, "op": "resolve", "url": f"{scheme}://{host}/watch?v=x"})["ok"] is True
	assert worker.call({"id": 2, "op": "flat_playlist", "url": f"https://{host}/playlist?list=x", "limit": 1})["ok"] is True


def test_validate_url_raises_for_rejected():
	for url in REJECTED_URLS:
		with pytest.raises(UnsupportedUrlError):
			validate_url(url)


def test_allowed_extractors_fullmatch_youtube_family():
	"""yt-dlp は抽出器の名前全体に fullmatch で当てるため、YouTube 系の名前全体に一致させる"""
	from worker import ALLOWED_EXTRACTORS
	import re
	allowed = ["youtube", "youtube:search", "youtube:tab", "youtube:playlist", "YoutubeYtBe", "youtube:music:search_url"]
	for name in allowed:
		assert any(re.fullmatch(p, name) for p in ALLOWED_EXTRACTORS), name
	for name in ["Generic", "generic", "vimeo", "twitch"]:
		assert not any(re.fullmatch(p, name) for p in ALLOWED_EXTRACTORS), name


class CachedDirectorHolder:
	"""_request_director を実物と同じく cached_property で持つ YoutubeDL の代用"""

	@functools.cached_property
	def _request_director(self) -> FakeDirector:
		"""Returns: 新しい FakeDirector"""
		return FakeDirector()


class InheritedDirectorHolder(CachedDirectorHolder):
	"""cached_property を親クラスから受け継ぐ YoutubeDL の代用 (MRO をたどることの確認用)"""


class PlainDirectorHolder:
	"""_request_director を通常の属性で持つ YoutubeDL の代用 (yt-dlp の将来の変更を想定する)"""

	def __init__(self, director: FakeDirector) -> None:
		"""Args: director はインスタンスの属性に置く接続"""
		self._request_director = director


def test_reset_closes_cached_property_director_including_inherited():
	"""cached_property の接続は、親クラスで定義されていても取り除いて閉じる"""
	import worker as worker_module

	for holder_type in (CachedDirectorHolder, InheritedDirectorHolder):
		instance = holder_type()
		director = FakeDirector()
		instance.__dict__["_request_director"] = director
		worker_module.reset_connections([instance])
		assert director.closed == 1
		assert "_request_director" not in instance.__dict__
		# 次の参照で作り直される
		assert isinstance(instance._request_director, FakeDirector)


def test_reset_skips_plain_attribute_director_and_logs_once(monkeypatch, capsys):
	"""接続が通常の属性なら取り除かずに飛ばし (以降の通信を壊さない)、型ごとに 1 回だけ記録する"""
	import worker as worker_module

	monkeypatch.setattr(worker_module, "_unsupported_director_types", set())
	director = FakeDirector()
	instance = PlainDirectorHolder(director)
	worker_module.reset_connections([instance])
	worker_module.reset_connections([PlainDirectorHolder(FakeDirector())])
	assert director.closed == 0
	assert instance._request_director is director
	assert capsys.readouterr().err.count("connection_reset: PlainDirectorHolder._request_director") == 1


def worker_with_clock(monkeypatch: pytest.MonkeyPatch) -> tuple[Any, list[float]]:
	"""
	時計を差し替えた Worker を作る。返す list の先頭を書き換えると時刻が進む。

	Args:
		monkeypatch: pytest の monkeypatch
	Returns:
		(Worker、時刻を持つ 1 要素の list)
	"""
	fake = install_fake_yt_dlp(monkeypatch)
	base = {"id": "vid", "title": "title", "url": "https://example.invalid/a?expire=1", "format_id": "251"}
	monkeypatch.setattr(fake.YoutubeDL, "extract_info", lambda self, url, download=False: dict(base))
	import worker as worker_module

	clock = [1000.0]
	monkeypatch.setattr(worker_module, "_now", lambda: clock[0])
	return worker_module.Worker(worker_module.build_options("cache", None, None)), clock


RESOLVE_REQUEST = {"op": "resolve", "url": "https://www.youtube.com/watch?v=x"}


def test_idle_resets_connections_before_next_request(monkeypatch, deno_on_path):
	import worker as worker_module

	worker, clock = worker_with_clock(monkeypatch)
	director = FakeDirector()
	worker.stream.__dict__["_request_director"] = director
	worker.handle(RESOLVE_REQUEST)
	clock[0] += worker_module.IDLE_RESET_SECONDS - 1
	worker.handle(RESOLVE_REQUEST)
	assert director.closed == 0
	clock[0] += worker_module.IDLE_RESET_SECONDS
	worker.handle(RESOLVE_REQUEST)
	assert director.closed == 1
	assert "_request_director" not in worker.stream.__dict__


def test_ping_does_not_keep_connections_alive(monkeypatch, deno_on_path):
	import worker as worker_module

	worker, clock = worker_with_clock(monkeypatch)
	worker.handle(RESOLVE_REQUEST)
	director = FakeDirector()
	worker.flat.__dict__["_request_director"] = director
	for _ in range(3):
		clock[0] += worker_module.IDLE_RESET_SECONDS / 2
		worker.handle({"op": "ping"})
	worker.handle(RESOLVE_REQUEST)
	assert director.closed == 1


def test_first_request_without_warmup_does_not_reset(monkeypatch, deno_on_path):
	worker, clock = worker_with_clock(monkeypatch)
	director = FakeDirector()
	worker.stream.__dict__["_request_director"] = director
	clock[0] += 10_000
	worker.handle(RESOLVE_REQUEST)
	assert director.closed == 0


def test_warmup_counts_as_network_use(monkeypatch, deno_on_path):
	import worker as worker_module

	worker, clock = worker_with_clock(monkeypatch)
	director = FakeDirector()
	worker.stream.__dict__["_request_director"] = director
	# 起動時の接続の準備の後に記録する (main が warm_up の直後に呼ぶ)
	worker.mark_network_use()
	clock[0] += worker_module.IDLE_RESET_SECONDS - 1
	worker.handle(RESOLVE_REQUEST)
	assert director.closed == 0
	worker.stream.__dict__["_request_director"] = director
	clock[0] += worker_module.IDLE_RESET_SECONDS + 1
	worker.handle(RESOLVE_REQUEST)
	assert director.closed == 1


def test_main_marks_network_use_after_warmup():
	import inspect

	import worker as worker_module

	source = inspect.getsource(worker_module.main)
	assert source.index("speedups.warm_up(") < source.index("worker.mark_network_use()")


def test_reset_failure_does_not_break_the_request(monkeypatch, deno_on_path, capsys):
	import worker as worker_module

	worker, clock = worker_with_clock(monkeypatch)
	worker.handle(RESOLVE_REQUEST)
	worker.stream.__dict__["_request_director"] = FakeDirector(fail=True)
	clock[0] += worker_module.IDLE_RESET_SECONDS + 1
	assert worker.handle(RESOLVE_REQUEST)["id"] == "vid"
	assert "connection_reset" in capsys.readouterr().err


def test_fallback_thread_resets_its_own_instances(monkeypatch):
	import worker as worker_module

	clock = [1000.0]
	monkeypatch.setattr(worker_module, "_now", lambda: clock[0])
	runner = worker_module.make_runner("test-idle")
	director = FakeDirector()

	def install(state: dict) -> int:
		"""実行スレッドの辞書に偽のインスタンスを置く"""
		instance = CachedDirectorHolder()
		instance.__dict__["_request_director"] = director
		state["x"] = instance
		return 0

	runner.run(install, 5.0)
	clock[0] += worker_module.IDLE_RESET_SECONDS + 1
	runner.run(lambda state: 0, 5.0)
	assert director.closed == 1


def install_warmup_recorder(
	monkeypatch: pytest.MonkeyPatch, fake: types.SimpleNamespace, fail: bool = False,
) -> list[tuple[str, float]]:
	"""
	偽の YoutubeDL に urlopen と cookiejar を足し、温めの要求を記録する。

	Args:
		monkeypatch: pytest の monkeypatch
		fake: install_fake_yt_dlp の戻り値
		fail: True なら urlopen で例外を送出する
	Returns:
		(URL、timeout) の記録の一覧 (呼ばれるたびに追記される)
	Example:
		opened = install_warmup_recorder(monkeypatch, fake)
	"""
	opened: list[tuple[str, float]] = []

	class Response:
		"""urlopen の応答の代用"""

		def __enter__(self) -> "Response":
			"""Returns: 自分"""
			return self

		def __exit__(self, *args: Any) -> None:
			"""何もしない"""

		def read(self) -> bytes:
			"""Returns: 空のバイト列"""
			return b""

	def urlopen(self: Any, request: FakeRequest) -> Response:
		"""Returns: 空の応答。Raises: OSError (fail のとき)"""
		opened.append((request.url, request.extensions["timeout"]))
		if fail:
			raise OSError("network down")
		return Response()

	monkeypatch.setattr(fake.YoutubeDL, "urlopen", urlopen, raising=False)
	monkeypatch.setattr(fake.YoutubeDL, "cookiejar", None, raising=False)
	return opened


def rewarm_worker(
	monkeypatch: pytest.MonkeyPatch, cookies: str | None, fail: bool = False,
) -> tuple[Any, list[float], list[tuple[str, float]]]:
	"""
	時計を差し替え、温めの要求を記録する Worker を作る。起動時の準備を済ませた状態にする。

	Args:
		monkeypatch: pytest の monkeypatch
		cookies: build_options に渡す Cookie の指定
		fail: True なら温めの要求が失敗する
	Returns:
		(Worker、時刻を持つ 1 要素の list、温めの要求の記録)
	Example:
		worker, clock, opened = rewarm_worker(monkeypatch, "firefox")
	"""
	fake = install_fake_yt_dlp(monkeypatch)
	base = {"id": "vid", "title": "title", "url": "https://example.invalid/a?expire=1", "format_id": "251"}
	monkeypatch.setattr(fake.YoutubeDL, "extract_info", lambda self, url, download=False: dict(base))
	opened = install_warmup_recorder(monkeypatch, fake, fail)
	import worker as worker_module

	clock = [1000.0]
	monkeypatch.setattr(worker_module, "_now", lambda: clock[0])
	worker = worker_module.Worker(worker_module.build_options("cache", cookies, None))
	worker.mark_network_use()
	return worker, clock, opened


def test_ping_after_idle_rewarms_after_the_response(monkeypatch, deno_on_path):
	"""放置の後の ping は通信せずに応答し、応答の後に接続を張り直して温める。温めた直後の要求では張り直さない"""
	import worker as worker_module

	worker, clock, opened = rewarm_worker(monkeypatch, "firefox")
	director = FakeDirector()
	worker.stream.__dict__["_request_director"] = director
	clock[0] += worker_module.IDLE_RESET_SECONDS + 1
	assert worker.handle({"op": "ping"})["pid"] == os.getpid()
	# 応答の前には通信しない
	assert opened == [] and director.closed == 0
	worker.after_response()
	assert director.closed == 1
	# Cookie ありは解決用の www と music、検索用と一覧用の www を温める
	assert [url for url, _ in opened] == [
		speedups.WARMUP_URL, speedups.WARMUP_MUSIC_URL, speedups.WARMUP_URL, speedups.WARMUP_URL]
	assert all(0 < timeout <= speedups.WARMUP_TIMEOUT_SECONDS for _, timeout in opened)
	# 温めた時刻を前の通信として扱う
	worker.stream.__dict__["_request_director"] = director
	clock[0] += worker_module.IDLE_RESET_SECONDS - 1
	worker.handle(RESOLVE_REQUEST)
	assert director.closed == 1


def test_rewarm_includes_pinned_instances(monkeypatch, deno_on_path):
	"""放置の後の張り直しで閉じた、形式を固定したインスタンスも温め直す"""
	import worker as worker_module

	worker, clock, opened = rewarm_worker(monkeypatch, None)
	pinned = worker._pinned_instance("251")
	assert pinned is not worker.stream
	director = FakeDirector()
	pinned.__dict__["_request_director"] = director
	warmed: list[Any] = []
	original = type(pinned).urlopen

	def recording_urlopen(self: Any, request: Any) -> Any:
		"""温めた YoutubeDL を記録してから元の urlopen を呼ぶ"""
		warmed.append(self)
		return original(self, request)

	monkeypatch.setattr(type(pinned), "urlopen", recording_urlopen)
	clock[0] += worker_module.IDLE_RESET_SECONDS + 1
	worker.handle({"op": "ping"})
	worker.after_response()
	assert director.closed == 1
	# Cookie なしは www を解決用・検索用・一覧用・固定した分で 1 回ずつ。固定した分は最後
	assert [url for url, _ in opened] == [speedups.WARMUP_URL] * 4
	assert warmed == [worker.stream, worker.searcher, worker.flat, pinned]


def test_ping_without_idle_does_not_touch_the_network(monkeypatch, deno_on_path):
	"""放置の閾値に届かない ping では通信しない。閾値を超えたときだけ 1 回温める"""
	import worker as worker_module

	worker, clock, opened = rewarm_worker(monkeypatch, None)
	step = worker_module.IDLE_RESET_SECONDS / 3
	for _ in range(2):
		clock[0] += step
		worker.handle({"op": "ping"})
		worker.after_response()
	assert opened == []
	for _ in range(3):
		clock[0] += step
		worker.handle({"op": "ping"})
		worker.after_response()
	# Cookie なしは www を解決用・検索用・一覧用で 1 回ずつ。3 回の ping のうち温めたのは 1 回だけ
	assert len(opened) == 3


def test_long_idle_rewarms_once_until_next_request(monkeypatch, deno_on_path):
	"""放置が続いても温めるのは 1 回だけ。次の要求の後の放置では、また 1 回温める"""
	import worker as worker_module

	worker, clock, opened = rewarm_worker(monkeypatch, None)
	for _ in range(6):
		clock[0] += worker_module.IDLE_RESET_SECONDS + 1
		worker.handle({"op": "ping"})
		worker.after_response()
	# Cookie なしは www を解決用・検索用・一覧用で 1 回ずつ。放置の間、温め直さない
	assert len(opened) == 3
	worker.handle(RESOLVE_REQUEST)
	clock[0] += worker_module.IDLE_RESET_SECONDS + 1
	worker.handle({"op": "ping"})
	worker.after_response()
	assert len(opened) == 6


def test_failed_rewarm_breaks_nothing(monkeypatch, deno_on_path, capsys):
	"""温めの要求が失敗しても例外を出さず、次の要求は通常どおり処理し、ping のたびに温め直さない"""
	import worker as worker_module

	worker, clock, opened = rewarm_worker(monkeypatch, None, fail=True)
	clock[0] += worker_module.IDLE_RESET_SECONDS + 1
	worker.handle({"op": "ping"})
	worker.after_response()
	assert len(opened) == 3
	assert "idle_rewarm: partial" in capsys.readouterr().err
	clock[0] += worker_module.IDLE_RESET_SECONDS / 2
	worker.handle({"op": "ping"})
	worker.after_response()
	assert len(opened) == 3
	assert worker.handle(RESOLVE_REQUEST)["id"] == "vid"


def test_rewarm_respects_the_total_limit(monkeypatch, deno_on_path):
	"""温めの合計の上限を使い切ったら、残りの URL は飛ばす"""
	fake = install_fake_yt_dlp(monkeypatch)
	opened = install_warmup_recorder(monkeypatch, fake)
	ydl = fake.YoutubeDL({})
	assert speedups.warm_up_connections([(ydl, (speedups.WARMUP_URL, speedups.WARMUP_MUSIC_URL))], 0.0) is False
	assert opened == []
	assert speedups.warm_up_connections([(ydl, (speedups.WARMUP_URL,))], 1.0) is True
	assert 0 < opened[0][1] <= 1.0


def test_main_rewarms_after_writing_the_response():
	"""応答を書き出して flush してから、放置の後の温めを行う (Rust 側の死活確認を遅らせない)"""
	import inspect

	import worker as worker_module

	source = inspect.getsource(worker_module.main)
	assert source.index("out.flush()") < source.index("worker.after_response()")


def install_player_refresh(
	monkeypatch: pytest.MonkeyPatch, state: str, needed: bool = False,
) -> list[tuple[bool, bool, str, bool]]:
	"""
	speedups のプレイヤーの URL の取り直しを、state を返して呼び出しを記録するものに替える。

	Args:
		monkeypatch: pytest の monkeypatch
		state: refresh_player_url が返す結果 (kept、failed など)
		needed: player_url_missing が返す値
	Returns:
		(include_missing、with_sts、呼んだスレッドの名前、ydl が Cookie を使うか) の記録の一覧 (取り直しのスレッドから追記される)
	Example:
		refreshed = install_player_refresh(monkeypatch, "kept", needed=True)
	"""
	refreshed: list[tuple[bool, bool, str, bool]] = []

	def refresh(ydl: Any, include_missing: bool = False, with_sts: bool = True) -> str:
		"""Returns: state。呼び出しを記録する"""
		cookies = "cookiesfrombrowser" in getattr(ydl, "params", {})
		refreshed.append((include_missing, with_sts, threading.current_thread().name, cookies))
		return state

	monkeypatch.setattr(speedups, "refresh_player_url", refresh)
	monkeypatch.setattr(speedups, "player_url_missing", lambda: needed)
	return refreshed


def record_warmed_instances(monkeypatch: pytest.MonkeyPatch, worker: Any) -> list[tuple[Any, str]]:
	"""
	温めの urlopen を受けた YoutubeDL と URL を記録する。install_warmup_recorder の後に呼ぶ。

	Args:
		monkeypatch: pytest の monkeypatch
		worker: 対象の Worker
	Returns:
		(YoutubeDL、URL) の記録の一覧
	"""
	warmed: list[tuple[Any, str]] = []
	original = type(worker.stream).urlopen

	def recording_urlopen(self: Any, request: Any) -> Any:
		"""温めた YoutubeDL を記録してから元の urlopen を呼ぶ"""
		warmed.append((self, request.url))
		return original(self, request)

	monkeypatch.setattr(type(worker.stream), "urlopen", recording_urlopen)
	return warmed


def test_warm_without_idle_and_fresh_player_returns_at_once(monkeypatch, deno_on_path):
	"""放置の閾値に届かず、プレイヤーの URL も期限内なら、温めは通信せずに返す"""
	worker, clock, opened = rewarm_worker(monkeypatch, "firefox")
	refreshed = install_player_refresh(monkeypatch, "kept", needed=False)
	director = FakeDirector()
	worker.stream.__dict__["_request_director"] = director
	result = worker.handle({"op": "warm"})
	assert result["reconnected"] is False
	assert result["requests"] == 0
	assert result["player_url"] == "fresh"
	assert opened == [] and director.closed == 0
	assert refreshed == []


@pytest.mark.parametrize(
	"cookies,needed,expected",
	[
		# Cookie ありは解決用の music の API と検索用の www。プレイヤーの URL を取り直すなら、その分を引く
		("firefox", False, ["stream:music", "searcher:www"]),
		("firefox", True, ["stream:music"]),
		# Cookie なしの解決用は www
		(None, False, ["stream:www", "searcher:www"]),
		(None, True, ["stream:www"]),
	],
)
def test_warm_after_idle_reconnects_within_two_requests(monkeypatch, deno_on_path, cookies, needed, expected):
	"""放置の後の温めは、接続をすべて閉じ、YouTube への要求を合わせて 2 回までに収める"""
	import worker as worker_module

	worker, clock, opened = rewarm_worker(monkeypatch, cookies)
	refreshed = install_player_refresh(monkeypatch, "kept", needed=needed)
	warmed = record_warmed_instances(monkeypatch, worker)
	director = FakeDirector()
	worker.flat.__dict__["_request_director"] = director
	clock[0] += worker_module.IDLE_RESET_SECONDS + 1
	result = worker.handle({"op": "warm"})
	assert result["reconnected"] is True
	assert result["requests"] <= worker_module.WARM_MAX_REQUESTS
	# 一覧用も閉じる (温めない分は使うときに張る)
	assert director.closed == 1
	names = {id(worker.stream): "stream", id(worker.searcher): "searcher"}
	hosts = {speedups.WARMUP_URL: "www", speedups.WARMUP_MUSIC_URL: "music"}
	assert [f"{names[id(ydl)]}:{hosts[url]}" for ydl, url in warmed] == expected
	if needed:
		# 取り直しは専用のスレッドで、STS を求めずに行う
		wait_for(lambda: len(refreshed) == 1, READ_TIMEOUT_SECS)
		assert refreshed == [(True, False, worker_module.PLAYER_REFRESH_THREAD_NAME, False)]
		assert result["player_url"] == "refreshing"


def test_warm_leaves_a_stale_player_url_to_the_next_resolve(monkeypatch, deno_on_path):
	"""覚えたプレイヤーの URL が期限切れなだけなら、温めでも応答の後でも取り直さない (次の解決がその URL ですぐ通るように)"""
	worker, clock, opened = rewarm_worker(monkeypatch, "firefox")
	refreshed: list[Any] = []
	monkeypatch.setattr(speedups, "refresh_player_url", lambda *args, **kwargs: refreshed.append(args) or "kept")
	monkeypatch.setattr(speedups, "_original_extract_player_url", lambda *args, **kwargs: None)
	memory = speedups.PlayerUrlMemory(10.0, clock=lambda: clock[0])
	monkeypatch.setattr(speedups, "PLAYER_URLS", memory)
	memory.put(speedups.IFRAME_PLAYER_KEY, "/s/player/abcd1234/player_ias.vflset/en_US/base.js")
	clock[0] += 11.0
	result = worker.handle({"op": "warm"})
	worker.after_response()
	assert result["player_url"] == "fresh"
	assert result["requests"] == 0
	# 取り直しのスレッドが動いていないこと
	assert worker._refresh_runner._tasks is None
	assert refreshed == []
	assert memory.get(speedups.IFRAME_PLAYER_KEY)[0] is not None


def test_warm_after_idle_counts_as_the_rewarm(monkeypatch, deno_on_path):
	"""温めた後は前の通信を今にし、続く ping の後で温め直さず、次の要求でも張り直さない"""
	import worker as worker_module

	worker, clock, opened = rewarm_worker(monkeypatch, None)
	install_player_refresh(monkeypatch, "kept", needed=False)
	clock[0] += worker_module.IDLE_RESET_SECONDS + 1
	worker.handle({"op": "ping"})
	worker.handle({"op": "warm"})
	worker.after_response()
	assert len(opened) == 2
	director = FakeDirector()
	worker.stream.__dict__["_request_director"] = director
	clock[0] += worker_module.IDLE_RESET_SECONDS - 1
	worker.handle(RESOLVE_REQUEST)
	assert director.closed == 0


def test_stale_player_url_is_refreshed_after_the_response(monkeypatch, deno_on_path, capsys):
	"""期限切れのプレイヤーの URL を使った要求の後、専用のスレッドで取り直す (STS も求める)。印が無ければ取らない"""
	import worker as worker_module

	worker, clock, opened = rewarm_worker(monkeypatch, "firefox")
	refreshed = install_player_refresh(monkeypatch, "kept")
	due = [False]
	monkeypatch.setattr(speedups, "player_url_refresh_due", lambda: due[0])
	worker.handle(RESOLVE_REQUEST)
	worker.after_response()
	assert refreshed == []
	due[0] = True
	worker.handle(RESOLVE_REQUEST)
	worker.after_response()
	wait_for(lambda: "player_url_refresh: kept" in capsys.readouterr().err, READ_TIMEOUT_SECS)
	# Cookie を使わないインスタンスで取り直す
	assert refreshed == [(False, True, worker_module.PLAYER_REFRESH_THREAD_NAME, False)]


def test_player_refresh_does_not_hold_up_the_main_loop(monkeypatch, deno_on_path):
	"""止まった取り直しを応答の後に待たず、実行中は重ねて投げない"""
	worker, clock, opened = rewarm_worker(monkeypatch, "firefox")
	monkeypatch.setattr(speedups, "player_url_refresh_due", lambda: True)
	release = threading.Event()
	calls: list[str] = []

	def stuck(ydl: Any, include_missing: bool = False, with_sts: bool = True) -> str:
		"""Returns: release が立つまで止まってから kept"""
		calls.append("refresh")
		release.wait(READ_TIMEOUT_SECS)
		return "kept"

	monkeypatch.setattr(speedups, "refresh_player_url", stuck)
	try:
		worker.after_response()
		wait_for(lambda: calls == ["refresh"], READ_TIMEOUT_SECS)
		# 取り直しが止まっていても、次の要求は待たずに処理できる。実行中は投げない
		assert worker.handle(RESOLVE_REQUEST)["id"] == "vid"
		worker.after_response()
		assert calls == ["refresh"]
	finally:
		release.set()


def test_failed_player_refresh_waits_before_retrying(monkeypatch, deno_on_path):
	"""取り直しに失敗したら、PLAYER_REFRESH_RETRY_SECONDS の間は応答のたびに試し直さない"""
	import worker as worker_module

	worker, clock, opened = rewarm_worker(monkeypatch, "firefox")
	refreshed = install_player_refresh(monkeypatch, "failed")
	monkeypatch.setattr(speedups, "player_url_refresh_due", lambda: True)
	worker.after_response()
	# 失敗を門に返し終える (実行中の印が外れる) まで待つ
	wait_for(lambda: len(refreshed) == 1 and not worker._refresh_gate._running, READ_TIMEOUT_SECS)
	clock[0] += worker_module.PLAYER_REFRESH_RETRY_SECONDS - 1
	worker.after_response()
	assert len(refreshed) == 1
	clock[0] += 1
	worker.after_response()
	wait_for(lambda: len(refreshed) == 2, READ_TIMEOUT_SECS)


def test_refresh_gate_allows_one_at_a_time_and_backs_off_after_failure():
	"""門は同時に 1 つだけ通し、失敗の後は retry_seconds の間通さない。成功の後はすぐ通す"""
	from worker import RefreshGate

	clock = [0.0]
	gate = RefreshGate(10.0, clock=lambda: clock[0])
	assert gate.try_begin() is True
	assert gate.try_begin() is False
	gate.finish(False)
	assert gate.try_begin() is False
	clock[0] += 10.0
	assert gate.try_begin() is True
	gate.finish(True)
	assert gate.try_begin() is True


def test_extractor_retries_fit_the_request_budget():
	"""1 回の取得の最悪 (無通信の打ち切り × 取り直しを含む回数) が、持ち時間から予備設定の分を引いた時間に収まる"""
	import worker as worker_module

	options = worker_module.build_options("cache", None, None)
	assert options["extractor_retries"] == worker_module.EXTRACTOR_RETRIES
	worst = worker_module.SOCKET_TIMEOUT_SECONDS * (worker_module.EXTRACTOR_RETRIES + 1)
	# Rust 側の既定の持ち時間 (resolve_timeout_secs 30 から余裕 2 秒を引いた 28 秒)
	budget = 28.0
	assert worst + worker_module.FALLBACK_MIN_SECONDS <= budget
	# 一覧は 1 ページの最悪を取り置き、取り直しの回数を減らす前 (10 秒 × 1 回 + 1 秒) より読める時間を縮めない
	list_worst = worker_module.LIST_SOCKET_TIMEOUT_SECONDS * (worker_module.EXTRACTOR_RETRIES + 1)
	assert worker_module.FLAT_LIST_RESERVE_SECONDS > list_worst
	assert worker_module.FLAT_LIST_RESERVE_SECONDS <= worker_module.SOCKET_TIMEOUT_SECONDS + 1.0


def test_list_instances_use_the_short_socket_timeout(monkeypatch, deno_on_path):
	"""一覧用のインスタンス (YouTube、SoundCloud、ニコニコ動画) は短い無通信の上限を使い、解決用と検索用は使わない"""
	install_fake_yt_dlp(monkeypatch)
	import worker as worker_module

	worker = worker_module.Worker(worker_module.build_options("cache", "firefox", None))
	short = worker_module.LIST_SOCKET_TIMEOUT_SECONDS
	assert worker.flat.params["socket_timeout"] == short
	assert worker._soundcloud.lister().params["socket_timeout"] == short
	assert worker._niconico.lister().params["socket_timeout"] == short
	assert worker.stream.params["socket_timeout"] == worker_module.SOCKET_TIMEOUT_SECONDS
	assert worker.searcher.params["socket_timeout"] == worker_module.SOCKET_TIMEOUT_SECONDS


def list_worker(monkeypatch: pytest.MonkeyPatch, results: dict[str, Any]) -> tuple[Any, list[dict[str, Any]]]:
	"""
	一覧の取得を記録する Worker を作る。extract_info は URL ごとに results の値を返す。

	Args:
		monkeypatch: pytest の monkeypatch
		results: URL と、その extract_info の戻り値の対応
	Returns:
		(Worker、extract_info の呼び出しの記録 (url、ie_key、process) の一覧)
	Example:
		worker, calls = list_worker(monkeypatch, {"https://www.youtube.com/playlist?list=x": {"entries": []}})
	"""
	fake = install_fake_yt_dlp(monkeypatch)
	calls: list[dict[str, Any]] = []

	def extract(self: Any, url: str, download: bool = False, ie_key: str | None = None, process: bool = True) -> Any:
		"""Returns: results の値。呼び出しを記録する"""
		calls.append({"url": url, "ie_key": ie_key, "process": process})
		return results[url]

	monkeypatch.setattr(fake.YoutubeDL, "extract_info", extract)
	import worker as worker_module

	return worker_module.Worker(worker_module.build_options("cache", None, None)), calls


def counted_entries(count: int, consumed: list[int], before_yield: Any = None) -> Any:
	"""
	要素を 1 件ずつ返すジェネレータ (yt-dlp のページごとの取得の代わり)。返した件数を consumed に記録する。

	Args:
		count: 返す件数
		consumed: 返した件数を入れる 1 要素の list
		before_yield: 各要素を返す直前 (読む側の next の中) に呼ぶ処理。返す件数を受け取る。None なら呼ばない
	Returns:
		要素のジェネレータ
	Example:
		entries = counted_entries(5, [0])
	"""
	for index in range(count):
		consumed[0] += 1
		if before_yield is not None:
			before_yield(consumed[0])
		yield {"id": f"id{index:09d}", "title": f"t{index}", "duration": index, "url": "x"}


PLAYLIST_URL = "https://www.youtube.com/playlist?list=PLabc"


def test_list_reads_entries_lazily_up_to_the_limit(monkeypatch, deno_on_path):
	"""一覧は yt-dlp に処理させずに 1 件ずつ読み、上限に達したら次を読まない (先のページを取らない)"""
	consumed = [0]
	worker, calls = list_worker(monkeypatch, {
		PLAYLIST_URL: {"_type": "playlist", "title": "list", "entries": counted_entries(10, consumed)},
	})
	result = worker.flat_playlist(PLAYLIST_URL, 3)
	assert [entry["id"] for entry in result["entries"]] == ["id000000000", "id000000001", "id000000002"]
	assert result["truncated"] is False and result["title"] == "list"
	assert consumed[0] == 3
	assert calls == [{"url": PLAYLIST_URL, "ie_key": None, "process": False}]


def test_list_is_truncated_when_the_budget_runs_low(monkeypatch, deno_on_path, capsys):
	"""持ち時間の残りが FLAT_LIST_RESERVE_SECONDS を下回ったら、次の要素を読まずに途中までの一覧を返す"""
	import worker as worker_module

	left = [100.0]
	monkeypatch.setattr(request_budget, "remaining", lambda: left[0])

	def spend(count: int) -> None:
		"""2 件目を返した後に、持ち時間の残りを足りなくする"""
		if count == 2:
			left[0] = worker_module.FLAT_LIST_RESERVE_SECONDS - 1

	consumed = [0]
	worker, _ = list_worker(monkeypatch, {
		PLAYLIST_URL: {"_type": "playlist", "title": "list", "entries": counted_entries(10, consumed, spend)},
	})
	result = worker.flat_playlist(PLAYLIST_URL, 100)
	assert [entry["id"] for entry in result["entries"]] == ["id000000000", "id000000001"]
	assert result["truncated"] is True
	assert consumed[0] == 2
	assert "list_truncated: 2 entries" in capsys.readouterr().err


def test_list_reads_the_first_entry_even_when_the_budget_is_low(monkeypatch, deno_on_path):
	"""最初のページは extract_info が取得済みのため、残りが足りなくても 1 件目までは読み、空の一覧にしない"""
	import worker as worker_module

	monkeypatch.setattr(request_budget, "remaining", lambda: worker_module.FLAT_LIST_RESERVE_SECONDS / 2)
	consumed = [0]
	worker, _ = list_worker(monkeypatch, {
		PLAYLIST_URL: {"_type": "playlist", "title": "list", "entries": counted_entries(10, consumed)},
	})
	result = worker.flat_playlist(PLAYLIST_URL, 100)
	assert [entry["id"] for entry in result["entries"]] == ["id000000000"]
	assert result["truncated"] is True
	assert consumed[0] == 1


def test_list_follows_redirects_with_a_limit(monkeypatch, deno_on_path):
	"""yt-dlp が返す転送はたどる。転送先の題名が無ければ転送元の題名を使い、転送が続きすぎたら失敗にする"""
	import worker as worker_module

	target = "https://www.youtube.com/playlist?list=PLtarget"
	worker, calls = list_worker(monkeypatch, {
		PLAYLIST_URL: {"_type": "url", "url": target, "ie_key": "YoutubeTab", "title": "origin"},
		target: {"_type": "playlist", "entries": [{"id": "a", "title": "A", "duration": 1}, None]},
	})
	result = worker.flat_playlist(PLAYLIST_URL, 10)
	assert [entry["id"] for entry in result["entries"]] == ["a"]
	assert result["title"] == "origin"
	assert calls[1] == {"url": target, "ie_key": "YoutubeTab", "process": False}

	loop = "https://www.youtube.com/playlist?list=PLloop"
	worker, calls = list_worker(monkeypatch, {loop: {"_type": "url", "url": loop}})
	with pytest.raises(ValueError):
		worker.flat_playlist(loop, 10)
	assert len(calls) == worker_module.MAX_LIST_REDIRECTS + 1


def test_pinned_instance_shares_the_loaded_cookies(monkeypatch, deno_on_path):
	"""形式を固定したインスタンスは、解決用のインスタンスが読み込んだ cookiejar を使い、Firefox の Cookie を読み直さない"""
	fake = install_fake_yt_dlp(monkeypatch)
	base = {"id": "vid", "title": "title", "url": "https://example.invalid/a?expire=1", "format_id": "251"}
	monkeypatch.setattr(fake.YoutubeDL, "extract_info", lambda self, url, download=False: dict(base))
	loads: list[object] = []

	def cookiejar(self: Any) -> object:
		"""Cookie の読み込みの代わり。読み込みのたびに新しい値を返す"""
		jar = object()
		loads.append(jar)
		return jar

	# yt-dlp と同じく cached_property にする (インスタンスの __dict__ に置いた値が優先される)
	cached = functools.cached_property(cookiejar)
	cached.__set_name__(fake.YoutubeDL, "cookiejar")
	monkeypatch.setattr(fake.YoutubeDL, "cookiejar", cached, raising=False)
	import worker as worker_module

	worker = worker_module.Worker(worker_module.build_options("cache", "firefox", None))
	jar = worker.stream.cookiejar
	worker.resolve("https://www.youtube.com/watch?v=x", "251")
	assert worker._pinned["251"].cookiejar is jar
	assert len(loads) == 1


def test_encode_response_logs_the_type_and_id_of_the_failure(capsys):
	"""直列化できない応答 (NaN) は internal の失敗応答に置き換え、型名と id を標準エラーへ記録する"""
	import worker as worker_module

	line = worker_module.encode_response({"id": 7, "ok": True, "result": {"duration": float("nan")}})
	response = json.loads(line)
	assert response == {"id": 7, "ok": False, "error": {"code": "internal", "message": "response could not be encoded"}}
	assert "encode_response: ValueError: id=7" in capsys.readouterr().err


def test_encode_response_replaces_lone_surrogates_in_one_line(capsys):
	"""UTF-8 にできない単独のサロゲートは ? に置き換え、正しい UTF-8 の 1 行の成功応答のまま送る"""
	import worker as worker_module

	line = worker_module.encode_response({"id": 3, "ok": True, "result": {"title": "a\udc80b\ud800", "uploader": "曲"}})
	assert line.endswith(b"\n") and line.count(b"\n") == 1
	response = json.loads(line.decode("utf-8"))
	assert response == {"id": 3, "ok": True, "result": {"title": "a?b?", "uploader": "曲"}}
	assert "encode_response" not in capsys.readouterr().err


def test_validate_url_accepts_bandcamp_tracks_and_albums() -> None:
	"""Bandcamp の曲とアルバムの URL を通し、ほかのパスと独自ドメインと偽装は断る"""
	assert validate_url("https://artist.bandcamp.com/track/song") == "https://artist.bandcamp.com/track/song"
	assert validate_url("https://artist.bandcamp.com/album/ep")
	bad_urls = (
		"https://artist.bandcamp.com/music",
		"https://bandcamp.com/radio?show=1",
		"https://evilbandcamp.com/track/x",
		"https://artist.bandcamp.com.evil.example/track/x",
		"https://artist.bandcamp.com@evil.example/track/x",
		"https://user:pw@artist.bandcamp.com/track/x",
		"https://artist.bandcamp.com:8443/track/x",
		"https://artist.bandcamp.com/tracks/x",
	)
	for bad in bad_urls:
		with pytest.raises(UnsupportedUrlError):
			validate_url(bad)


def test_allowed_extractors_fullmatch_bandcamp_only() -> None:
	"""Bandcamp の曲とアルバムの抽出器だけを通し、weekly などは通さない"""
	import re

	from worker import ALLOWED_EXTRACTORS

	for name in ("Bandcamp", "Bandcamp:album"):
		assert any(re.fullmatch(p, name) for p in ALLOWED_EXTRACTORS), name
	for name in ("Bandcamp:weekly", "Bandcamp:user", "BandcampExtra"):
		assert not any(re.fullmatch(p, name) for p in ALLOWED_EXTRACTORS), name


BANDCAMP_TRACK_URL = "https://jst.bandcamp.com/track/entropy"
BANDCAMP_STREAM_URL = "https://t4.bcbits.com/stream/x/mp3-128/1?p=0&ts=1796035927&t=a&token=1796035927_b"


def resolve_with_stream_url(monkeypatch: pytest.MonkeyPatch, page_url: str, stream_url: str) -> dict[str, Any]:
	"""
	extract_info が stream_url を返す Worker で page_url を解決する。

	Args:
		monkeypatch: pytest の monkeypatch
		page_url: 解決する URL
		stream_url: 偽の extract_info が返す再生用の URL
	Returns:
		Worker.resolve の戻り値
	Example:
		resolve_with_stream_url(monkeypatch, BANDCAMP_TRACK_URL, BANDCAMP_STREAM_URL)["expires_at"]
	"""
	fake = install_fake_yt_dlp(monkeypatch)

	def extract(self: Any, url: str, download: bool = False) -> dict[str, Any]:
		"""Returns: 固定の動画情報"""
		return {"id": "1", "title": "t", "url": stream_url, "format_id": "mp3-128", "thumbnail": "https://f4.bcbits.com/img/a.jpg"}

	monkeypatch.setattr(fake.YoutubeDL, "extract_info", extract)
	import worker as worker_module

	worker = worker_module.Worker(worker_module.build_options("cache", None, None))
	return worker.resolve(page_url, None)


def test_bandcamp_expiry_is_read_from_ts(monkeypatch, deno_on_path) -> None:
	"""bcbits.com の URL は ts= を期限として返し、thumbnail も返す"""
	result = resolve_with_stream_url(monkeypatch, BANDCAMP_TRACK_URL, BANDCAMP_STREAM_URL)
	assert result["expires_at"] == 1796035927
	assert result["thumbnail"] == "https://f4.bcbits.com/img/a.jpg"


def test_ts_is_ignored_outside_bcbits(monkeypatch, deno_on_path) -> None:
	"""bcbits.com 以外のホストの ts= は期限にしない。YouTube の expire= は今のまま"""
	other = resolve_with_stream_url(monkeypatch, BANDCAMP_TRACK_URL, "https://example.invalid/a?ts=123")
	assert other["expires_at"] is None
	youtube = resolve_with_stream_url(monkeypatch, "https://www.youtube.com/watch?v=jNQXAC9IVRw", "https://x.invalid/a?expire=99&ts=5")
	assert youtube["expires_at"] == 99


def test_flat_entries_carry_url_for_non_youtube(monkeypatch, deno_on_path) -> None:
	"""YouTube 以外の要素には url を付け、YouTube の要素は今と同じ鍵だけ"""
	album = "https://jst.bandcamp.com/album/ep"
	worker, _ = list_worker(monkeypatch, {
		album: {"_type": "playlist", "title": "EP", "entries": [
			{"id": "1317106790", "url": BANDCAMP_TRACK_URL, "title": "Entropy", "duration": None, "ie_key": "Bandcamp"},
			{"id": "jNQXAC9IVRw", "url": "https://www.youtube.com/watch?v=jNQXAC9IVRw", "title": "Y", "duration": 1},
		]},
	})
	result = worker.flat_playlist(album, 10)
	assert result["entries"][0] == {"id": "1317106790", "title": "Entropy", "duration": None, "url": BANDCAMP_TRACK_URL}
	assert result["entries"][1] == {"id": "jNQXAC9IVRw", "title": "Y", "duration": 1}


SOUNDCLOUD_TRACK_URL = "https://soundcloud.com/forss/flickermood"
SOUNDCLOUD_SET_URL = "https://soundcloud.com/leviryan/sets/out-of-spite"
HLS_INFO = {
	"id": "1", "title": "t", "url": "https://playback.media-streaming.soundcloud.cloud/x/playlist.m3u8?Policy=p&Signature=s",
	"format_id": "hls_aac_160k", "protocol": "m3u8_native", "ext": "m4a", "filesize": 123,
	"webpage_url": SOUNDCLOUD_TRACK_URL,
}


def test_validate_url_accepts_soundcloud_forms() -> None:
	"""SoundCloud の曲・プレイリスト・曲の番号の形を通し、他を断る"""
	for url in (
		SOUNDCLOUD_TRACK_URL,
		"https://m.soundcloud.com/forss/flickermood",
		"https://www.soundcloud.com/forss/flickermood",
		"https://soundcloud.com/forss/flickermood/s-AbC",
		SOUNDCLOUD_SET_URL,
		"https://soundcloud.com/leviryan/sets/out-of-spite/s-AbC",
		"https://api-v2.soundcloud.com/tracks/1378971022",
		"https://api-v2.soundcloud.com/tracks/1378971022?secret_token=s-XyZ",
	):
		assert validate_url(url) == url
	for url in (
		"https://soundcloud.com/forss",
		"https://soundcloud.com/forss/sets",
		"https://soundcloud.com/forss/likes",
		"https://soundcloud.com/discover/sets",
		"https://soundcloud.com/you/library",
		"https://soundcloud.com/forss/flickermood?utm=1",
		"https://soundcloud.com/forss/flickermood/",
		"https://api-v2.soundcloud.com/tracks/1?client_id=x",
		"https://api-v2.soundcloud.com/tracks/1?secret_token=s-a&client_id=x",
		"https://api-v2.soundcloud.com/tracks/abc",
		"https://api-v2.soundcloud.com/users/1",
		"https://evilsoundcloud.com/a/b",
		"https://soundcloud.com.evil.example/a/b",
		"https://on.soundcloud.com/AbCd1",
		"https://soundcloud.com:8443/a/b",
		"https://user:pw@soundcloud.com/a/b",
	):
		with pytest.raises(UnsupportedUrlError):
			validate_url(url)
	assert not is_soundcloud_url("soundcloud.com", "/forss", "")


def test_classify_drm_is_soundcloud_only() -> None:
	"""共通の分類は DRM の文言を drm にしない (YouTube の DRM の動画は internal のまま)。DRM の判定は別の関数で行う"""
	assert classify_error("ERROR: [youtube] jNQXAC9IVRw: This video is DRM protected") == "internal"
	assert classify_error("This track is not available in your country") == "geo_blocked"
	assert is_drm_protected("ERROR: [soundcloud] 123: This video is DRM protected")
	assert not is_drm_protected("This track is not available in your country")


def test_mask_soundcloud_text_hides_private_tokens() -> None:
	"""限定公開の鍵 (/s-<token> と secret_token=) を伏せ、ほかはそのまま残す"""
	assert mask_soundcloud_text("ERROR: [soundcloud:set] a/sets/b/s-AbC_1-x: HTTP Error 404") == (
		"ERROR: [soundcloud:set] a/sets/b/s-***: HTTP Error 404"
	)
	assert mask_soundcloud_text("https://api-v2.soundcloud.com/tracks/1?secret_token=s-XyZ&client_id=c") == (
		"https://api-v2.soundcloud.com/tracks/1?secret_token=***&client_id=c"
	)
	assert mask_soundcloud_text("ERROR: [soundcloud] forss/flickermood: HTTP Error 404") == (
		"ERROR: [soundcloud] forss/flickermood: HTTP Error 404"
	)
	assert soundcloud_log_label("https://soundcloud.com/a/sets/b/s-AbC") == "https://soundcloud.com/a/sets/b/s-***"
	assert soundcloud_log_label("https://api-v2.soundcloud.com/tracks/1?secret_token=s-XyZ") == (
		"https://api-v2.soundcloud.com/tracks/1"
	)


def test_allowed_extractors_fullmatch_soundcloud_tracks_and_sets_only() -> None:
	"""SoundCloud の曲とプレイリストの抽出器だけを通し、ユーザーや検索は通さない"""
	import re

	from worker import ALLOWED_EXTRACTORS

	for name in ("Soundcloud", "soundcloud:set"):
		assert any(re.fullmatch(p, name) for p in ALLOWED_EXTRACTORS), name
	for name in ("soundcloud:user", "soundcloud:search", "SoundcloudEmbed"):
		assert not any(re.fullmatch(p, name) for p in ALLOWED_EXTRACTORS), name


def soundcloud_worker(monkeypatch: pytest.MonkeyPatch, results: dict[str, Any], cookies: str | None = None) -> tuple[Any, list[dict[str, Any]]]:
	"""
	extract_info の呼び出し (インスタンスの設定と url) を記録する Worker を作る。

	Args:
		monkeypatch: pytest の monkeypatch
		results: URL と、その extract_info の戻り値 (または送出する例外) の対応
		cookies: Worker に渡す Cookie の指定
	Returns:
		(Worker、呼び出しの記録 (params、url) の一覧)
	Example:
		worker, calls = soundcloud_worker(monkeypatch, {SOUNDCLOUD_TRACK_URL: HLS_INFO})
	"""
	fake = install_fake_yt_dlp(monkeypatch)
	calls: list[dict[str, Any]] = []

	def extract(self: Any, url: str, download: bool = False, ie_key: str | None = None, process: bool = True) -> Any:
		"""Returns: results の値。呼び出しを記録する。Raises: 値が例外のときはそれ"""
		calls.append({"params": self.params, "url": url})
		value = results[url]
		if isinstance(value, Exception):
			raise value
		return value

	monkeypatch.setattr(fake.YoutubeDL, "extract_info", extract)
	import worker as worker_module

	return worker_module.Worker(worker_module.build_options("cache", cookies, None)), calls


def test_soundcloud_resolve_hls_has_no_cookies_and_no_expiry(monkeypatch, deno_on_path) -> None:
	"""SoundCloud の解決は Cookie なしの専用の形式で 1 回だけ取得し、HLS は期限と大きさを None にする"""
	from worker import SOUNDCLOUD_FORMAT

	worker, calls = soundcloud_worker(monkeypatch, {SOUNDCLOUD_TRACK_URL: HLS_INFO}, cookies="firefox")
	result = worker.resolve(SOUNDCLOUD_TRACK_URL, None)
	assert len(calls) == 1
	assert calls[0]["params"]["format"] == SOUNDCLOUD_FORMAT
	assert not any(key in calls[0]["params"] for key in ("cookiesfrombrowser", "cookiefile"))
	assert result["protocol"] == "m3u8_native"
	assert result["expires_at"] is None
	assert result["filesize"] is None
	assert result["webpage_url"] == SOUNDCLOUD_TRACK_URL
	assert result["fallback"] is False


def test_soundcloud_resolve_progressive_keeps_expiry_and_filesize(monkeypatch, deno_on_path) -> None:
	"""progressive の MP3 は URL の期限と大きさを今までどおり返す"""
	info = {**HLS_INFO, "format_id": "http_mp3_128", "protocol": "https", "url": "https://x.invalid/a.mp3?expire=77"}
	worker, _ = soundcloud_worker(monkeypatch, {SOUNDCLOUD_TRACK_URL: info})
	result = worker.resolve(SOUNDCLOUD_TRACK_URL, None)
	assert result["expires_at"] == 77
	assert result["filesize"] == 123


def test_soundcloud_resolve_rejects_preview_format(monkeypatch, deno_on_path) -> None:
	"""選ばれた形式が試聴なら preview を返し、取り直さない"""
	import worker as worker_module

	preview = {**HLS_INFO, "format_id": "hls_aac_160k_preview"}
	worker, calls = soundcloud_worker(monkeypatch, {SOUNDCLOUD_TRACK_URL: preview}, cookies="firefox")
	with pytest.raises(worker_module.PreviewOnlyError) as raised:
		worker.resolve(SOUNDCLOUD_TRACK_URL, None)
	assert worker_module.error_response(1, raised.value)["error"]["code"] == "preview"
	assert len(calls) == 1


def test_soundcloud_failures_are_final_and_classified(monkeypatch, deno_on_path) -> None:
	"""SoundCloud の DRM と地域制限は取り直さず、それぞれ drm と geo_blocked になる (Cookie と予備設定があっても 1 回だけ)"""
	import worker as worker_module
	from conftest import FakeDownloadError

	for message, code in (
		("ERROR: [soundcloud] 1: This video is DRM protected", "drm"),
		("ERROR: [soundcloud] 1: This track is not available in your country", "geo_blocked"),
		("ERROR: [soundcloud] 1: HTTP Error 403: Forbidden", "internal"),
	):
		worker, calls = soundcloud_worker(monkeypatch, {SOUNDCLOUD_TRACK_URL: FakeDownloadError(message)}, cookies="firefox")
		assert worker.fallback_ready is True
		with pytest.raises(worker_module.SoundCloudFailedError) as raised:
			worker.resolve(SOUNDCLOUD_TRACK_URL, None)
		assert worker_module.error_response(1, raised.value)["error"]["code"] == code
		assert len(calls) == 1


def test_soundcloud_list_drm_is_classified_as_drm(monkeypatch, deno_on_path) -> None:
	"""SoundCloud のプレイリストの一覧の取得が DRM 保護で失敗したら drm になる"""
	import worker as worker_module
	from conftest import FakeDownloadError

	failure = FakeDownloadError("ERROR: [soundcloud:set] leviryan/sets/out-of-spite: This video is DRM protected")
	worker, calls = soundcloud_worker(monkeypatch, {SOUNDCLOUD_SET_URL: failure})
	with pytest.raises(worker_module.SoundCloudFailedError) as raised:
		worker.flat_playlist(SOUNDCLOUD_SET_URL, 10)
	assert worker_module.error_response(1, raised.value)["error"]["code"] == "drm"
	assert len(calls) == 1


def test_soundcloud_failure_message_hides_private_token(monkeypatch, deno_on_path) -> None:
	"""限定公開のプレイリストの失敗の文言は、応答で /s-<token> を伏せる"""
	import worker as worker_module
	from conftest import FakeDownloadError

	url = f"{SOUNDCLOUD_SET_URL}/s-SeCrEt1"
	failure = FakeDownloadError("ERROR: [soundcloud:set] leviryan/sets/out-of-spite/s-SeCrEt1: HTTP Error 404: Not Found")
	worker, _ = soundcloud_worker(monkeypatch, {url: failure})
	with pytest.raises(worker_module.SoundCloudFailedError) as raised:
		worker.flat_playlist(url, 10)
	error = worker_module.error_response(1, raised.value)["error"]
	assert error["code"] == "not_found"
	assert "SeCrEt1" not in error["message"]
	assert "out-of-spite/s-***" in error["message"]


def test_soundcloud_logger_hides_private_token(monkeypatch, deno_on_path, capsys) -> None:
	"""SoundCloud のインスタンスのロガーは鍵を伏せて出す。YouTube のロガーは今までのものを使う"""
	import worker as worker_module

	worker, _ = soundcloud_worker(monkeypatch, {})
	logger = worker._soundcloud.base["logger"]
	assert isinstance(logger, worker_module.SoundCloudStderrLogger)
	assert type(worker._stream_base["logger"]) is StderrLogger
	logger.error("ERROR: [soundcloud:set] a/sets/b/s-SeCrEt1: HTTP Error 404")
	logger.warning("[soundcloud:set] a/sets/b/s-SeCrEt2: something")
	err = capsys.readouterr().err
	assert "SeCrEt" not in err
	assert "[error] ERROR: [soundcloud:set] a/sets/b/s-***: HTTP Error 404" in err


def test_soundcloud_list_truncated_log_hides_private_token(monkeypatch, deno_on_path, capsys) -> None:
	"""限定公開のプレイリストを途中までにした記録は、URL の鍵を伏せる"""
	import worker as worker_module

	left = [100.0]
	monkeypatch.setattr(request_budget, "remaining", lambda: left[0])

	def spend(count: int) -> None:
		"""1 件目を返した後に、持ち時間の残りを足りなくする"""
		if count == 1:
			left[0] = worker_module.FLAT_LIST_RESERVE_SECONDS - 1

	url = f"{SOUNDCLOUD_SET_URL}/s-SeCrEt1"
	worker, _ = soundcloud_worker(monkeypatch, {
		url: {"_type": "playlist", "title": "Spite", "entries": counted_entries(5, [0], spend)},
	})
	assert worker.flat_playlist(url, 10)["truncated"] is True
	err = capsys.readouterr().err
	assert "SeCrEt1" not in err
	assert f"list_truncated: 1 entries: {SOUNDCLOUD_SET_URL}/s-***" in err


def test_soundcloud_pinned_format_uses_own_instance(monkeypatch, deno_on_path) -> None:
	"""format_id の固定は SoundCloud の専用インスタンスの format に使う。同じ形式のインスタンスは使い回す"""
	worker, calls = soundcloud_worker(monkeypatch, {SOUNDCLOUD_TRACK_URL: HLS_INFO})
	worker.resolve(SOUNDCLOUD_TRACK_URL, "hls_aac_160k")
	worker.resolve(SOUNDCLOUD_TRACK_URL, "hls_aac_160k")
	assert [call["params"]["format"] for call in calls] == ["hls_aac_160k", "hls_aac_160k"]
	assert calls[0]["params"] is calls[1]["params"]
	assert "cookiesfrombrowser" not in calls[0]["params"]


def test_soundcloud_flat_playlist_uses_cookieless_flat_and_keeps_url(monkeypatch, deno_on_path) -> None:
	"""プレイリストの一覧は Cookie なしの一覧用インスタンスで取り、各要素の url を残す"""
	track_url = "https://api-v2.soundcloud.com/tracks/1378971022?secret_token=s-XyZ"
	worker, calls = soundcloud_worker(monkeypatch, {
		SOUNDCLOUD_SET_URL: {"_type": "playlist", "title": "Spite", "entries": [
			{"id": "1378971022", "url": track_url, "title": "A", "duration": 10},
		]},
	}, cookies="firefox")
	result = worker.flat_playlist(SOUNDCLOUD_SET_URL, 10)
	assert result["entries"] == [{"id": "1378971022", "title": "A", "duration": 10, "url": track_url}]
	params = calls[0]["params"]
	assert params["extract_flat"] == "in_playlist"
	assert "cookiesfrombrowser" not in params


def test_search_uses_cookieless_searcher_that_skips_ytcfg(monkeypatch, deno_on_path) -> None:
	"""検索は Cookie なしで ytcfg の取得を省く検索用インスタンスで取る。プレイリストは今までどおり Cookie ありの一覧用"""
	playlist_url = "https://www.youtube.com/playlist?list=PLabc"
	worker, calls = soundcloud_worker(monkeypatch, {
		"ytsearch1:q": {"_type": "playlist", "entries": [{"id": "dQw4w9WgXcQ", "title": "A", "duration": 1}]},
		playlist_url: {"_type": "playlist", "title": "L", "entries": [{"id": "dQw4w9WgXcQ", "title": "A", "duration": 1}]},
	}, cookies="firefox")
	assert [entry["id"] for entry in worker.search("q", 1)["entries"]] == ["dQw4w9WgXcQ"]
	worker.flat_playlist(playlist_url, 10)
	search_params, list_params = calls[0]["params"], calls[1]["params"]
	assert search_params["extractor_args"] == {"youtubetab": {"skip": ["webpage"]}}
	assert search_params["extract_flat"] == "in_playlist"
	assert "cookiesfrombrowser" not in search_params
	assert list_params["cookiesfrombrowser"] == ("firefox",)
	assert "extractor_args" not in list_params
	assert worker.searcher in worker._main_instances()


NICONICO_VIDEO_URL = "https://www.nicovideo.jp/watch/sm9"
NICONICO_MYLIST_URL = "https://www.nicovideo.jp/mylist/12345"
NICONICO_COOKIE_TEXT = "nicosid=a; Domain=.nicovideo.jp; Path=/; user_session=s; domand_bid=b; Expires=1"
NICONICO_INFO = {
	"id": "sm9", "title": "t", "url": "https://delivery.domand.nicovideo.jp/x/playlist.m3u8?s=1",
	"format_id": "audio-aac-192kbps", "protocol": "m3u8_native", "ext": "m4a", "filesize": 123,
	"webpage_url": NICONICO_VIDEO_URL, "availability": "public", "cookies": NICONICO_COOKIE_TEXT,
	"http_headers": {"User-Agent": "ua"},
}


def test_niconico_validate_url() -> None:
	"""動画とマイリストの正規化した形は通り、他の形は unsupported_url になる"""
	assert validate_url(NICONICO_VIDEO_URL) == NICONICO_VIDEO_URL
	assert validate_url(NICONICO_MYLIST_URL) == NICONICO_MYLIST_URL
	assert validate_url("https://www.nicovideo.jp/watch/so123") and validate_url("https://www.nicovideo.jp/watch/nm1")
	for url in (
		"https://www.nicovideo.jp/series/1",
		"https://www.nicovideo.jp/user/1",
		"https://www.nicovideo.jp:8443/watch/sm9",
		"https://user:pw@www.nicovideo.jp/watch/sm9",
		"https://www.nicovideo.jp/watch/sm9?ref=x",
		"https://www.nicovideo.jp/watch/1234",
		"https://nico.ms/sm9",
		"https://sp.nicovideo.jp/watch/sm9",
		"https://evilnicovideo.jp/watch/sm9",
	):
		with pytest.raises(UnsupportedUrlError):
			validate_url(url)


def test_is_niconico_url_and_paid_restriction() -> None:
	"""is_niconico_url は正規化した形だけを通し、is_paid_restriction は 3 つの文言だけに当たる"""
	from protocol import is_niconico_url, is_paid_restriction

	assert is_niconico_url("www.nicovideo.jp", "/watch/sm9")
	assert not is_niconico_url("nicovideo.jp", "/watch/sm9")
	assert is_paid_restriction("ERROR: [niconico] sm9: Premium members only")
	assert is_paid_restriction("PPV video, payment information required")
	assert is_paid_restriction("Channel members only")
	assert not is_paid_restriction("Sensitive content, login required")
	assert classify_error("ERROR: [niconico] sm9: Premium members only") != "paid"


def niconico_worker(monkeypatch: pytest.MonkeyPatch, results: dict[str, Any], cookies: str | None = "firefox") -> tuple[Any, list[dict[str, Any]]]:
	"""
	ニコニコ動画の試験用の Worker を作る (soundcloud_worker と同じ差し替え)。

	Args:
		monkeypatch: pytest の monkeypatch
		results: URL と extract_info の戻り値 (または送出する例外) の対応
		cookies: Worker に渡す Cookie の指定
	Returns:
		(Worker、呼び出しの記録の一覧)
	Example:
		worker, calls = niconico_worker(monkeypatch, {NICONICO_VIDEO_URL: NICONICO_INFO})
	"""
	return soundcloud_worker(monkeypatch, results, cookies)


def test_niconico_uses_youtube_cookie_option(monkeypatch, deno_on_path) -> None:
	"""ニコニコ動画の設定は YouTube と同じ Cookie の指定を持ち、speedups の項目を持たず、予備設定で取り直さない"""
	import worker as worker_module
	from conftest import FakeDownloadError

	worker, calls = niconico_worker(monkeypatch, {NICONICO_VIDEO_URL: FakeDownloadError("ERROR: [niconico] sm9: HTTP Error 404")})
	with pytest.raises(worker_module.NiconicoFailedError):
		worker.resolve(NICONICO_VIDEO_URL, None)
	assert len(calls) == 1
	params = calls[0]["params"]
	assert params["cookiesfrombrowser"] == worker._stream_base["cookiesfrombrowser"] == ("firefox",)
	assert "extractor_args" not in params
	assert "impersonate" not in params


def test_niconico_format_selection(monkeypatch, deno_on_path) -> None:
	"""渡す format は NICONICO_FORMAT。format_id の固定はその形式になる"""
	from worker import NICONICO_FORMAT

	worker, calls = niconico_worker(monkeypatch, {NICONICO_VIDEO_URL: NICONICO_INFO})
	worker.resolve(NICONICO_VIDEO_URL, None)
	worker.resolve(NICONICO_VIDEO_URL, "audio-aac-64kbps")
	assert [call["params"]["format"] for call in calls] == [NICONICO_FORMAT, "audio-aac-64kbps"]
	assert NICONICO_FORMAT == "bestaudio[format_id^=audio-aac]/bestaudio"


def test_niconico_paid_by_availability(monkeypatch, deno_on_path) -> None:
	"""availability が public 以外なら paid、public と None なら成功する"""
	import worker as worker_module

	for availability in ("premium_only", "subscriber_only", "needs_auth"):
		worker, _ = niconico_worker(monkeypatch, {NICONICO_VIDEO_URL: {**NICONICO_INFO, "availability": availability}})
		with pytest.raises(worker_module.NiconicoFailedError) as raised:
			worker.resolve(NICONICO_VIDEO_URL, None)
		assert worker_module.error_response(1, raised.value)["error"]["code"] == "paid"
	for availability in ("public", None):
		worker, _ = niconico_worker(monkeypatch, {NICONICO_VIDEO_URL: {**NICONICO_INFO, "availability": availability}})
		assert worker.resolve(NICONICO_VIDEO_URL, None)["id"] == "sm9"


def test_niconico_paid_by_login_message(monkeypatch, deno_on_path) -> None:
	"""ログインを求める失敗は、有料の 3 つの文言が paid、センシティブの 2 つの文言が age_restricted になる"""
	import worker as worker_module
	from conftest import FakeDownloadError

	for message, code in (
		("ERROR: [niconico] sm9: Premium members only", "paid"),
		("ERROR: [niconico] sm9: PPV video, payment information required", "paid"),
		("ERROR: [niconico] sm9: Channel members only", "paid"),
		("ERROR: [niconico] sm9: Sensitive content, login required", "age_restricted"),
		("ERROR: [niconico] sm9: Sensitive content, adjust display settings to watch", "age_restricted"),
		("ERROR: [niconico] sm9: HTTP Error 404: Not Found", "not_found"),
		("ERROR: [niconico] sm9: Video unavailable, set to private", "private"),
	):
		worker, calls = niconico_worker(monkeypatch, {NICONICO_VIDEO_URL: FakeDownloadError(message)})
		with pytest.raises(worker_module.NiconicoFailedError) as raised:
			worker.resolve(NICONICO_VIDEO_URL, None)
		assert worker_module.error_response(1, raised.value)["error"]["code"] == code, message
		assert len(calls) == 1


def test_niconico_hls_cookie_only_domand_bid(monkeypatch, deno_on_path) -> None:
	"""hls_cookie は domand_bid だけ。無ければ internal。http_headers に Cookie を入れない"""
	import worker as worker_module

	worker, _ = niconico_worker(monkeypatch, {NICONICO_VIDEO_URL: {
		**NICONICO_INFO, "http_headers": {"User-Agent": "ua", "Cookie": "user_session=s"},
	}})
	result = worker.resolve(NICONICO_VIDEO_URL, None)
	assert result["hls_cookie"] == "domand_bid=b"
	assert "Cookie" not in {key.title() for key in result["http_headers"]}
	assert "user_session" not in json.dumps(result)

	worker, _ = niconico_worker(monkeypatch, {NICONICO_VIDEO_URL: {**NICONICO_INFO, "cookies": "nicosid=a; Path=/"}})
	with pytest.raises(worker_module.NiconicoFailedError) as raised:
		worker.resolve(NICONICO_VIDEO_URL, None)
	assert worker_module.error_response(1, raised.value)["error"]["code"] == "internal"


def test_niconico_response_hls_fields(monkeypatch, deno_on_path) -> None:
	"""HLS の応答は protocol が m3u8_native で、filesize と expires_at が None、fallback は False"""
	worker, _ = niconico_worker(monkeypatch, {NICONICO_VIDEO_URL: NICONICO_INFO})
	result = worker.resolve(NICONICO_VIDEO_URL, None)
	assert result["protocol"] == "m3u8_native"
	assert result["filesize"] is None
	assert result["expires_at"] is None
	assert result["fallback"] is False


NICONICO_OGP_URL = "https://goptim.video.nimg.jp/thumbnail/1280x720?s=blur"
NICONICO_PLAYER_URL = "https://img.cdn.nimg.jp/s/nicovideo/thumbnails/9/9.original/a960x540l.webp?key=k"
NICONICO_LARGE_URL = "https://nicovideo.cdn.nimg.jp/thumbnails/9/9.L"


def test_niconico_thumbnail_prefers_player(monkeypatch, deno_on_path) -> None:
	"""サムネイルは再生マークの入る ogp ではなく player を選ぶ。player が無ければ largeUrl、候補が無ければ ogp のまま"""
	thumbnails = [
		{"id": "url", "url": "https://nicovideo.cdn.nimg.jp/thumbnails/9/9"},
		{"id": "largeUrl", "url": NICONICO_LARGE_URL},
		{"id": "player", "url": NICONICO_PLAYER_URL},
		{"id": "ogp", "url": NICONICO_OGP_URL},
	]
	info = {**NICONICO_INFO, "thumbnail": NICONICO_OGP_URL, "thumbnails": thumbnails}
	import worker as worker_module

	worker, _ = niconico_worker(monkeypatch, {NICONICO_VIDEO_URL: info})
	assert worker.resolve(NICONICO_VIDEO_URL, None)["thumbnail"] == NICONICO_PLAYER_URL

	without_player = [item for item in thumbnails if item["id"] != "player"]
	assert worker_module.niconico_thumbnail({**info, "thumbnails": without_player}) == NICONICO_LARGE_URL
	broken = [{"id": "player", "url": None}, "x", {"id": "ogp", "url": NICONICO_OGP_URL}]
	assert worker_module.niconico_thumbnail({**info, "thumbnails": broken}) == NICONICO_OGP_URL
	assert worker_module.niconico_thumbnail({"thumbnail": NICONICO_OGP_URL}) == NICONICO_OGP_URL
	assert worker_module.niconico_thumbnail({}) is None


def test_niconico_mylist_entries_keep_unavailable(monkeypatch, deno_on_path) -> None:
	"""マイリストの一覧の要素は、有料や削除済みの動画も含めてすべて url を持って返る"""
	entries = [
		{"id": f"sm{n}", "url": f"https://www.nicovideo.jp/watch/sm{n}", "title": f"t{n}", "duration": None, "availability": a}
		for n, a in ((1, "public"), (2, "premium_only"), (3, None))
	]
	worker, calls = niconico_worker(monkeypatch, {NICONICO_MYLIST_URL: {"_type": "playlist", "title": "M", "entries": entries}})
	result = worker.flat_playlist(NICONICO_MYLIST_URL, 10)
	assert [entry["url"] for entry in result["entries"]] == [f"https://www.nicovideo.jp/watch/sm{n}" for n in (1, 2, 3)]
	assert calls[0]["params"]["extract_flat"] == "in_playlist"
	assert calls[0]["params"]["cookiesfrombrowser"] == ("firefox",)


def test_allowed_extractors_fullmatch_niconico() -> None:
	"""ニコニコ動画の動画とマイリストの抽出器だけを通す"""
	import re

	from worker import ALLOWED_EXTRACTORS

	for name in ("Niconico", "niconico:playlist"):
		assert any(re.fullmatch(p, name) for p in ALLOWED_EXTRACTORS), name
	for name in ("niconico:series", "niconico:user", "NiconicoLive"):
		assert not any(re.fullmatch(p, name) for p in ALLOWED_EXTRACTORS), name


def test_youtube_response_has_no_hls_cookie(monkeypatch, deno_on_path) -> None:
	"""YouTube の解決の応答の hls_cookie は None"""
	worker, _ = niconico_worker(monkeypatch, {"https://www.youtube.com/watch?v=jNQXAC9IVRw": {
		"id": "jNQXAC9IVRw", "title": "t", "url": "https://x.invalid/a?expire=9", "format_id": "251",
	}})
	assert worker.resolve("https://www.youtube.com/watch?v=jNQXAC9IVRw", None)["hls_cookie"] is None


def test_niconico_logs_no_cookie(monkeypatch, deno_on_path, capsys) -> None:
	"""ワーカーのロガーに URL とエラーを出す解決 解決でも、標準エラーに domand_bid の値が出ない"""
	secret = "SeCrEtDomandBid"
	info = {**NICONICO_INFO, "cookies": f"nicosid=a; Path=/; domand_bid={secret}; Expires=1"}
	worker, _ = niconico_worker(monkeypatch, {})

	def extract(self: Any, url: str, download: bool = False, ie_key: str | None = None, process: bool = True) -> Any:
		"""ロガーへ URL を出して info を返す。Returns: info"""
		self.params["logger"].info(f"[niconico] extracting {url}")
		self.params["logger"].warning(f"[niconico] {url}: warning")
		return info

	monkeypatch.setattr(type(worker._niconico.stream(None)), "extract_info", extract)
	assert worker.resolve(NICONICO_VIDEO_URL, None)["hls_cookie"] == f"domand_bid={secret}"
	response = worker.handle({"id": 1, "op": "resolve", "url": NICONICO_VIDEO_URL})
	assert response["hls_cookie"] == f"domand_bid={secret}"
	err = capsys.readouterr().err
	assert "[info] [niconico] extracting" in err
	assert secret not in err and "domand_bid" not in err


def test_niconico_no_formats_is_paid(monkeypatch, deno_on_path) -> None:
	"""形式が無い失敗は、ニコニコ動画では paid、YouTube では今までの分類のまま"""
	import worker as worker_module
	from conftest import FakeDownloadError

	message = "ERROR: [niconico] sm9: No video formats found!; please report this issue on https://github.com/yt-dlp/yt-dlp"
	worker, calls = niconico_worker(monkeypatch, {NICONICO_VIDEO_URL: FakeDownloadError(message)})
	with pytest.raises(worker_module.NiconicoFailedError) as raised:
		worker.resolve(NICONICO_VIDEO_URL, None)
	assert worker_module.error_response(1, raised.value)["error"]["code"] == "paid"
	assert len(calls) == 1

	youtube_message = message.replace("[niconico] sm9", "[youtube] jNQXAC9IVRw")
	before = classify_error(youtube_message)
	assert before != "paid"
	assert worker_module.error_response(1, FakeDownloadError(youtube_message))["error"]["code"] == before
	soundcloud = FakeDownloadError(message.replace("[niconico] sm9", "[soundcloud] 1"))
	assert worker_module.classify_error(str(soundcloud)) == before


def test_soundcloud_api_track_path_rejects_non_ascii_digits() -> None:
	"""SoundCloud の曲の ID は ASCII の数字だけを通し、全角の数字は断る"""
	assert validate_url("https://api-v2.soundcloud.com/tracks/123") == "https://api-v2.soundcloud.com/tracks/123"
	with pytest.raises(UnsupportedUrlError):
		validate_url("https://api-v2.soundcloud.com/tracks/１２３")


@pytest.mark.parametrize(
	"value,expected",
	[
		("Mozilla/5.0 (X)", "Mozilla/5.0 (X)"),
		('  "User-Agent: Mozilla/5.0 (X)"  ', "Mozilla/5.0 (X)"),
		("user-agent:Mozilla/5.0", "Mozilla/5.0"),
		("'   '", ""),
		("", ""),
	],
)
def test_normalize_user_agent(value, expected):
	"""設定の User-Agent から引用符とヘッダー名を取り除く"""
	import worker as worker_module

	assert worker_module.normalize_user_agent(value) == expected


def test_build_options_sets_accept_language_and_user_agent():
	"""全要求に Accept-Language を付け、正規化した User-Agent は空でなければ付ける"""
	import worker as worker_module

	options = worker_module.build_options("cache", None, '"User-Agent: UA/1.0"')
	assert options["http_headers"] == {
		"Accept-Language": worker_module.ACCEPT_LANGUAGE,
		"User-Agent": "UA/1.0",
	}
	without_agent = worker_module.build_options("cache", None, None)
	assert without_agent["http_headers"] == {"Accept-Language": worker_module.ACCEPT_LANGUAGE}
