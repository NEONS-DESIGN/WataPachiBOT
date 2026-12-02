//! コマンドの解析・文面の差し込み・一覧のページの Embed のベンチ。

use std::hint::black_box;
use std::path::Path;

use criterion::{criterion_group, criterion_main, Criterion};
use watapachi_bot::commands::parse;
use watapachi_bot::config::{Config, LimitsConfig};
use watapachi_bot::domain::{GuildId, TrackKey};
use watapachi_bot::gateway::route::AttachmentSummary;
use watapachi_bot::messages::Messages;
use watapachi_bot::ui::embed::{track_page, TrackLine};

/// 検索語の長さ (文字数)。
const LONG_QUERY_CHARS: usize = 2000;
/// 一覧の 1 ページの行数。
const PAGE_LINES: u32 = 10;
/// 解析のベンチの接頭辞。
const PREFIX: &str = "?";
/// 文面の設定ファイル。
const MESSAGES_PATH: &str = "messages/ja.toml";
/// 設定の例のファイル。
const CONFIG_PATH: &str = "config.example.toml";

/// 解析の上限の設定。
fn limits() -> LimitsConfig {
	LimitsConfig {
		queue_limit_max: 10_000,
		playlist_limit_max: 500,
		alone_timeout_max_secs: 600,
		actor_mailbox: 64,
		actor_idle_timeout_secs: 60,
	}
}

/// コマンドの解析 (`parse`) を計測する。
fn bench_parse(c: &mut Criterion) {
	let limits = limits();
	let none = AttachmentSummary::default();
	let long = format!("?p {}", "あ".repeat(LONG_QUERY_CHARS));
	let mut group = c.benchmark_group("parse");
	group.bench_function("short_command", |b| {
		b.iter(|| {
			parse(
				PREFIX,
				black_box("?skip"),
				black_box(&limits),
				black_box(&none),
			)
		})
	});
	group.bench_function("search_2000_chars", |b| {
		b.iter(|| {
			parse(
				PREFIX,
				black_box(&long),
				black_box(&limits),
				black_box(&none),
			)
		})
	});
	group.finish();
}

/// 文面の差し込み (`Messages::render`) を計測する。
fn bench_render(c: &mut Criterion) {
	let messages = Messages::load(Path::new(MESSAGES_PATH)).unwrap();
	let args = [("prefix", "?"), ("vol_min", "0"), ("vol_max", "200")];
	c.bench_function("render_3_args", |b| {
		b.iter(|| messages.render(black_box("help.usage_vol"), black_box(&args)))
	});
}

/// 一覧のページの Embed (`track_page`) を計測する。
fn bench_track_page(c: &mut Criterion) {
	let ui = Config::load(Path::new(CONFIG_PATH)).unwrap().ui;
	let lines: Vec<TrackLine> = (1..=PAGE_LINES)
		.map(|n| TrackLine {
			number: n,
			key: TrackKey(format!("vid{n:08}")),
			title: format!("曲の題名 [Official] (Remix) {n}"),
			duration_s: Some(180 + n),
		})
		.collect();
	let guild = GuildId::new(1);
	c.bench_function("track_page_10_lines", |b| {
		b.iter(|| {
			track_page(
				"キュー".to_owned(),
				black_box(&lines),
				black_box(&ui),
				black_box(guild),
			)
		})
	});
}

criterion_group!(benches, bench_parse, bench_render, bench_track_page);
criterion_main!(benches);
