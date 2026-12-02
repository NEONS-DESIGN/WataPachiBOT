//! キューの操作 (DB) のベンチ。
//!
//! - 変更する操作は本番の DbWriter と同じく 1 つの取引の中で走らせる
//! - 本番と同じ WAL・synchronous = NORMAL の一時ファイルの DB に、1 万件を入れる
//! - 1 万件を入れた DB を 1 度だけ作り、変更する操作は計測のたびに複製して使う
//! - 複製と接続の準備は計測の外で行う

use std::path::PathBuf;

use criterion::{criterion_group, criterion_main, BatchSize, Criterion};
use rand::rngs::StdRng;
use rand::SeedableRng;
use rusqlite::Connection;
use tempfile::TempDir;
use watapachi_bot::db::migrate;
use watapachi_bot::db::queue::{self, NewQueueItem};
use watapachi_bot::domain::{GuildId, TrackKey, UserId};

/// キューの件数。
const QUEUE_LEN: u32 = 10_000;
/// 追加の件数の上限 (キューの件数より大きくする)。
const QUEUE_LIMIT: u32 = 20_000;
/// 取り出す位置 (1 始まり)。
const TAKE_INDEX: u32 = 5000;
/// 範囲の削除の開始と終わり (1 始まり)。
const REMOVE_START: u32 = 1000;
/// 範囲の削除の終わり。
const REMOVE_END: u32 = 2000;
/// 一覧の 1 ページの件数。
const PAGE_SIZE: u32 = 10;
/// 並べ替えの乱数の種。
const SHUFFLE_SEED: u64 = 7;
/// 試験用のサーバーの ID。
const GUILD: u64 = 1;
/// 試験用の依頼者の ID。
const REQUESTER: u64 = 7;

/// `count` 件の追加する曲。
fn items(count: u32) -> Vec<NewQueueItem> {
	(0..count)
		.map(|n| NewQueueItem {
			key: TrackKey(format!("vid{n:08}")),
			title: format!("title {n}"),
			duration_s: Some(n),
			requester_id: UserId::new(REQUESTER),
		})
		.collect()
}

/// 本番の書き込みと同じ WAL と synchronous = NORMAL で `path` を開く。
fn open_like_production(path: &PathBuf) -> Connection {
	let conn = Connection::open(path).unwrap();
	conn.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get::<_, String>(0))
		.unwrap();
	conn.pragma_update(None, "synchronous", "NORMAL").unwrap();
	conn
}

/// 本番の DbWriter と同じく、1 つの取引の中で `job` を走らせる。
fn in_transaction<T>(conn: &Connection, job: impl FnOnce(&Connection) -> T) -> T {
	conn.execute_batch("BEGIN").unwrap();
	let out = job(conn);
	conn.execute_batch("COMMIT").unwrap();
	out
}

/// 移行を済ませた空の DB を `path` に作る。
fn open_migrated(path: &PathBuf) -> Connection {
	let conn = open_like_production(path);
	migrate::apply(&conn).unwrap();
	conn
}

/// 1 万件を入れた DB の雛形を作る。
fn template(dir: &TempDir) -> PathBuf {
	let path = dir.path().join("template.db");
	let conn = open_migrated(&path);
	in_transaction(&conn, |c| {
		queue::append(c, GuildId::new(GUILD), &items(QUEUE_LEN), QUEUE_LIMIT).unwrap()
	});
	// 閉じるときに WAL を本体へ書き戻すので、本体のファイルだけを複製できる
	drop(conn);
	path
}

/// 雛形を複製して開く。
fn copy_open(dir: &TempDir, template: &PathBuf, n: &mut u64) -> Connection {
	*n += 1;
	let path = dir.path().join(format!("copy{n}.db"));
	std::fs::copy(template, &path).unwrap();
	let conn = open_like_production(&path);
	// 計測の外で複製を消して容量を保つ
	let _ = std::fs::remove_file(dir.path().join(format!("copy{}.db", *n - 1)));
	conn
}

/// 追加 (`append`) の計測。空の DB に 1 万件を入れる。
fn bench_append(c: &mut Criterion) {
	let dir = TempDir::new().unwrap();
	let all = items(QUEUE_LEN);
	let mut n = 0u64;
	c.bench_function("append_10000", |b| {
		b.iter_batched(
			|| {
				n += 1;
				open_migrated(&dir.path().join(format!("append{n}.db")))
			},
			|conn| {
				in_transaction(&conn, |c| {
					queue::append(c, GuildId::new(GUILD), &all, QUEUE_LIMIT).unwrap()
				})
			},
			BatchSize::PerIteration,
		)
	});
}

/// 取り出し・範囲の削除・並べ替え・一覧を 1 万件のキューで計測する。
fn bench_ops(c: &mut Criterion) {
	let dir = TempDir::new().unwrap();
	let tpl = template(&dir);
	let guild = GuildId::new(GUILD);
	let mut n = 0u64;
	let mut group = c.benchmark_group("queue_10000");
	group.bench_function("take_at_5000", |b| {
		b.iter_batched(
			|| copy_open(&dir, &tpl, &mut n),
			|conn| in_transaction(&conn, |c| queue::take_at(c, guild, TAKE_INDEX).unwrap()),
			BatchSize::PerIteration,
		)
	});
	group.bench_function("remove_range_1000_2000", |b| {
		b.iter_batched(
			|| copy_open(&dir, &tpl, &mut n),
			|conn| {
				in_transaction(&conn, |c| {
					queue::remove_range(c, guild, REMOVE_START, REMOVE_END).unwrap()
				})
			},
			BatchSize::PerIteration,
		)
	});
	group.bench_function("shuffle", |b| {
		b.iter_batched(
			|| copy_open(&dir, &tpl, &mut n),
			|conn| {
				let mut rng = StdRng::seed_from_u64(SHUFFLE_SEED);
				in_transaction(&conn, |c| queue::shuffle(c, guild, &mut rng).unwrap())
			},
			BatchSize::PerIteration,
		)
	});
	let conn = open_like_production(&tpl);
	group.bench_function("list_last_page", |b| {
		b.iter(|| queue::list(&conn, guild, QUEUE_LEN - PAGE_SIZE, PAGE_SIZE).unwrap())
	});
	group.bench_function("list_all", |b| {
		b.iter(|| queue::list(&conn, guild, 0, QUEUE_LEN).unwrap())
	});
	group.finish();
}

criterion_group!(benches, bench_append, bench_ops);
criterion_main!(benches);
