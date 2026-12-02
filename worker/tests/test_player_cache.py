"""
前処理済みプレイヤーのキャッシュの一覧と掃除の試験。
- 偽の yt_dlp を sys.modules に置き、キャッシュの場所は tmp_path の下にする
"""
import os
import pathlib
import types

from conftest import install_fake_yt_dlp
import player_cache
import speedups

SECTION = "challenge-solver"


def make_ydl(root: pathlib.Path) -> types.SimpleNamespace:
	"""
	キャッシュの場所だけを持つ YoutubeDL の代用を作る。

	Args:
		root: キャッシュのルートのディレクトリ
	Returns:
		cache._get_root_dir を持つ名前空間
	Example:
		ydl = make_ydl(tmp_path)
	"""
	return types.SimpleNamespace(cache=types.SimpleNamespace(_get_root_dir=lambda: str(root)))


def make_player_files(root: pathlib.Path, count: int) -> list[pathlib.Path]:
	"""
	更新日時が古い順に並ぶプレイヤーのキャッシュのファイルと、無関係なファイルを作る。

	Args:
		root: キャッシュのルートのディレクトリ
		count: プレイヤーのファイルの数
	Returns:
		古い順のプレイヤーのファイルの一覧
	Example:
		files = make_player_files(tmp_path, 4)
	"""
	section = root / SECTION
	section.mkdir(parents=True)
	(section / "other,3Ax.json").write_text("{}", encoding="utf-8")
	files = []
	for index in range(count):
		path = section / f"player,3Ahttps,3A,2F,2Fexample,2Fv{index}.json"
		path.write_text("{}", encoding="utf-8")
		# 更新日時が確実に異なるよう、秒単位で離す
		os.utime(path, (1_000_000 + index * 100, 1_000_000 + index * 100))
		files.append(path)
	return files


def test_lists_newest_first_and_ignores_other_keys(monkeypatch, tmp_path):
	install_fake_yt_dlp(monkeypatch)
	files = make_player_files(tmp_path, 3)
	listed = player_cache.player_cache_files(make_ydl(tmp_path))
	assert listed == list(reversed(files))


def test_file_vanishing_during_listing_does_not_raise(monkeypatch, tmp_path):
	install_fake_yt_dlp(monkeypatch)
	files = make_player_files(tmp_path, 3)

	real_stat = pathlib.Path.stat

	def vanished(self: pathlib.Path, *args: object, **kwargs: object) -> os.stat_result:
		"""一覧の途中で他のワーカーに消されたものとして、プレイヤーのファイルの stat だけを失敗させる (glob 自体は通す)"""
		if self.name.startswith("player,"):
			raise FileNotFoundError(str(self))
		return real_stat(self, *args, **kwargs)

	monkeypatch.setattr(pathlib.Path, "stat", vanished)
	assert player_cache.player_cache_files(make_ydl(tmp_path)) == []
	assert all(os.path.exists(path) for path in files)


def test_missing_cache_dir_returns_empty(monkeypatch, tmp_path):
	install_fake_yt_dlp(monkeypatch)
	assert player_cache.player_cache_files(make_ydl(tmp_path)) == []


def test_prune_removes_old_versions_and_keeps_new(monkeypatch, tmp_path):
	install_fake_yt_dlp(monkeypatch)
	files = make_player_files(tmp_path, 4)
	assert speedups._prune_player_cache(make_ydl(tmp_path)) is True
	keep = speedups.PLAYER_CACHE_KEEP
	assert [path.exists() for path in files] == [False] * (4 - keep) + [True] * keep
	# 無関係なキーのファイルは消さない
	assert (tmp_path / SECTION / "other,3Ax.json").exists()
