//! GuildActor の失敗時の手順 (解決の失敗、曲の失敗、接続の回復) の試験。
//! - 環境と待ちの補助は `support/actor_env.rs` にある。音声、解決、通知は偽実装、DB は一時ディレクトリの実 DB
//! - 「起きないこと」は目印 (`Env::barrier`) で、それより前のメッセージの処理を終えたことを確かめてから見る
//! - 時間を止めた試験では、試験側は tokio のタイマーを待たず、`tokio::time::advance` だけで時間を進める
//! - 待ち時間、確認の間隔、回数の上限は config.example.toml の値を読む

#[path = "support/actor_env.rs"]
mod actor_env;
#[path = "support/fake_audio.rs"]
mod fake_audio;
#[path = "support/fake_notifier.rs"]
mod fake_notifier;
#[path = "support/fake_resolver.rs"]
mod fake_resolver;

use std::time::Duration;

use actor_env::*;
use fake_audio::{AudioCall, AudioOp, FakeAudio};
use twilight_model::id::Id;
use watapachi_bot::audio::access::{AccessVerdict, Denial};
use watapachi_bot::audio::backend::{
	AudioError, AudioEvent, DisconnectKind, PlayRequest, VoiceHealth,
};
use watapachi_bot::db::settings;
use watapachi_bot::domain::{ChannelId, Priority, ResolveError, ResolveErrorCode, TrackKey};
use watapachi_bot::guild::message::GuildCommand;
use watapachi_bot::guild::notifier::Card;

/// 時間を止めた試験で、時刻の直前を見るために引く時間。
const JUST_BEFORE: Duration = Duration::from_millis(1);
/// 曲の失敗で偽の音声が返す位置。
const FAILED_AT: Duration = Duration::from_secs(30);
/// 回復のときに偽の音声が返す位置。
const LOST_AT: Duration = Duration::from_secs(42);
/// 曲の開始 (`TrackStarted`) が届くまでの時間 (広告の秒数を待つ準備に相当)。猶予と異常の回数の合計より長い。
const START_DELAY: Duration = Duration::from_secs(20);

fn worker_error(code: ResolveErrorCode) -> ResolveError {
	ResolveError::Worker {
		code,
		message: "test".to_string(),
	}
}

fn count_calls(audio: &FakeAudio, pred: impl Fn(&AudioCall) -> bool) -> usize {
	audio.calls().iter().filter(|c| pred(c)).count()
}

fn connects(audio: &FakeAudio) -> usize {
	count_calls(audio, |c| matches!(c, AudioCall::Connect { .. }))
}

fn last_play(audio: &FakeAudio) -> PlayRequest {
	plays(audio).pop().unwrap()
}

/// 指定のキーの通知の、曲名の引数を順に返す。
fn titles_of(env: &Env, key: &str) -> Vec<String> {
	env.notices()
		.into_iter()
		.filter(|(_, n)| n.key == key)
		.filter_map(|(_, n)| {
			n.args
				.into_iter()
				.find(|(name, _)| *name == "title")
				.map(|(_, value)| value)
		})
		.collect()
}

/// 動画 URL の `?p` で 1 曲を再生し、再生の開始まで処理させる。
async fn play_one(env: &Env, id: &TrackKey) {
	env.set_videos(&[id]);
	env.play(&watch_url(id));
	wait_until("再生の開始", || started(&env.audio, id)).await;
	env.barrier().await;
}

/// 今の曲の失敗を音声バックエンドから知らせる。
async fn fail_track(env: &Env, id: &TrackKey) {
	let track = track_for(&env.audio, id).unwrap();
	env.audio
		.emit(AudioEvent::TrackFailed {
			track,
			error: AudioError::Failed("test".to_string()),
		})
		.await;
}

/// 今の曲の開始を音声バックエンドから知らせる。健全性の猶予はここから数える。
async fn start_track(env: &Env, id: &TrackKey) {
	let track = track_for(&env.audio, id).unwrap();
	env.audio.emit(AudioEvent::TrackStarted { track }).await;
	env.barrier().await;
}

/// 送信が無い (暗号化も未暗号化も送らなかったも増えない) 健全性を返すようにする。
fn send_no_frames(env: &Env) {
	env.audio.set_health_step(VoiceHealth {
		dave_version: Some(1),
		encrypted_frames: 0,
		plaintext_frames: 0,
		withheld_frames: 0,
	});
}

async fn lose_connection(env: &Env) {
	env.audio
		.emit(AudioEvent::Disconnected {
			reason: DisconnectKind::Lost,
		})
		.await;
}

/// 接続の回数と再生の回数が揃うまで待つ (回復の完了)。
async fn wait_rejoined(env: &Env, connects_total: usize, plays_total: usize) {
	wait_until("回復の完了", || {
		connects(&env.audio) == connects_total && plays(&env.audio).len() == plays_total
	})
	.await;
	env.barrier().await;
}

/// `rate_limited` の n 回目のやり直しまでの待ち時間 (倍々で、上限あり)。
fn backoff(env: &Env, retry: u32) -> Duration {
	let base = env.config.worker.rate_limit_backoff_secs;
	let max = env.config.worker.rate_limit_backoff_max_secs;
	let secs = base.saturating_mul(1u64 << (retry - 1)).min(max);
	Duration::from_secs(secs)
}

#[tokio::test]
async fn resolve_failures_skip_with_reason() {
	let env = Env::new();
	let (a, b, c, d, e) = (vid('a'), vid('b'), vid('c'), vid('d'), vid('e'));
	env.set_playlist(&[&a, &b, &c, &d, &e]);
	let cases = [
		(&a, ResolveErrorCode::NotFound, "error.video_not_found"),
		(&b, ResolveErrorCode::Private, "error.video_private"),
		(&c, ResolveErrorCode::GeoBlocked, "error.video_geo_blocked"),
		(
			&d,
			ResolveErrorCode::AgeRestricted,
			"error.video_age_restricted",
		),
	];
	for (id, code, _) in &cases {
		env.resolver.set_result(id, Err(worker_error(*code)));
	}

	env.play(PLAYLIST_URL);
	wait_until("5 曲目の再生", || started(&env.audio, &e)).await;
	env.barrier().await;

	// やり直さずに、曲名と理由を通知して飛ばす
	for (id, _, key) in &cases {
		assert_eq!(titles_of(&env, key), vec![title(id)], "{key}");
		assert_eq!(env.resolver.resolve_count(id), 1, "{key}");
		assert!(!started(&env.audio, id));
	}
	assert!(!env.has_notice("error.track_skipped"));
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &e)]);
	assert_eq!(env.playback()[0].item.key, e);
}

#[tokio::test]
async fn internal_error_retries_then_skips() {
	let env = Env::new();
	let (a, b, c) = (vid('a'), vid('b'), vid('c'));
	env.set_playlist(&[&a, &b, &c]);
	let internal = || Err(worker_error(ResolveErrorCode::Internal));
	// a はずっと失敗し、b は 2 回失敗してから成功する
	env.resolver.set_result(&a, internal());
	env.resolver.push_results(&b, vec![internal(), internal()]);
	let retries = env.config.worker.max_retries as usize;

	env.play(PLAYLIST_URL);
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;

	assert_eq!(env.resolver.resolve_count(&a), 1 + retries);
	assert_eq!(titles_of(&env, "error.track_skipped"), vec![title(&a)]);
	assert!(!started(&env.audio, &a));
	assert_eq!(env.resolver.resolve_count(&b), 3);
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &b)]);
	assert_eq!(
		titles_of(&env, "play.now_playing"),
		vec![title(&b)],
		"やり直して成功した曲は通常どおり再生する"
	);
}

#[tokio::test(start_paused = true)]
async fn rate_limited_waits_with_backoff() {
	let limited = || Err(worker_error(ResolveErrorCode::RateLimited));

	// 2 回の制限の後に成功する曲は、待ってからやり直して再生する
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.resolver.push_results(&a, vec![limited(), limited()]);
	env.play(PLAYLIST_URL);
	wait_until("待機の通知", || env.has_notice("play.rate_limited")).await;
	env.barrier().await;
	for retry in 1..=2u32 {
		let delay = backoff(&env, retry);
		tokio::time::advance(delay - JUST_BEFORE).await;
		settle().await;
		env.barrier().await;
		assert_eq!(
			env.resolver.resolve_count(&a),
			retry as usize,
			"待ち時間の前にやり直さない"
		);
		tokio::time::advance(JUST_BEFORE).await;
		wait_until("やり直し", || {
			env.resolver.resolve_count(&a) == retry as usize + 1
		})
		.await;
	}
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;
	assert_eq!(env.count_notice("play.rate_limited"), 1);
	assert!(!env.has_notice("error.track_skipped"));
}

#[tokio::test(start_paused = true)]
async fn rate_limited_exhaustion_stops_without_losing_tracks() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.resolver
		.set_result(&a, Err(worker_error(ResolveErrorCode::RateLimited)));
	env.play(PLAYLIST_URL);
	wait_until("待機の通知", || env.has_notice("play.rate_limited")).await;
	env.barrier().await;

	// 上限の回数だけ待ってやり直し、それでも制限されたら飛ばさずに止める
	let retries = env.config.worker.max_retries;
	for retry in 1..=retries {
		tokio::time::advance(backoff(&env, retry)).await;
		wait_until("やり直し", || {
			env.resolver.resolve_count(&a) == retry as usize + 1
		})
		.await;
	}
	wait_until("停止の案内", || {
		env.has_notice("error.rate_limited_stopped")
	})
	.await;
	env.barrier().await;

	assert_eq!(env.queue_ids(), vec![a.clone(), b.clone()]);
	assert!(env.playback().is_empty());
	assert!(disconnected(&env.audio));
	assert!(plays(&env.audio).is_empty());
	assert_eq!(env.resolver.resolve_count(&b), 0);
	assert_eq!(
		env.notice_args("error.rate_limited_stopped"),
		Some(vec![("prefix", env.config.bot.prefix.clone())])
	);
	assert_eq!(env.count_notice("play.rate_limited"), 1);
	assert!(!env.has_notice("error.track_skipped"));
	assert!(!env.has_notice("error.fetch_stopped"));

	// 止めた後は解決も通知も増えない
	let resolves = env.resolver.resolve_count(&a);
	for _ in 0..3 {
		tokio::time::advance(Duration::from_secs(
			env.config.worker.rate_limit_backoff_max_secs,
		))
		.await;
		settle().await;
	}
	env.barrier().await;
	assert_eq!(env.resolver.resolve_count(&a), resolves);
	assert_eq!(env.count_notice("error.rate_limited_stopped"), 1);
}

#[tokio::test(start_paused = true)]
async fn paused_resolve_waits_until_retry_at_without_counting() {
	let env = Env::new();
	let a = vid('a');
	env.set_playlist(&[&a]);
	let wait = Duration::from_secs(env.config.worker.rate_limit_backoff_max_secs);
	let retries = env.config.worker.max_retries as usize;
	// やり直しの上限より多く Paused を返してから成功する
	let paused: Vec<_> = (0..=retries)
		.map(|_| {
			Err(ResolveError::Paused {
				retry_at: tokio::time::Instant::now() + wait,
			})
		})
		.collect();
	env.resolver.push_results(&a, paused);
	env.play(PLAYLIST_URL);
	wait_until("待機の通知", || env.has_notice("play.rate_limited")).await;
	env.barrier().await;

	// retry_at まで待ってからやり直す。Paused は回数に数えないため、上限を超えても飛ばさない
	tokio::time::advance(wait - JUST_BEFORE).await;
	settle().await;
	env.barrier().await;
	assert_eq!(
		env.resolver.resolve_count(&a),
		1,
		"retry_at の前にやり直さない"
	);
	advance_until(&env, "1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;
	assert_eq!(env.resolver.resolve_count(&a), retries + 2);
	assert_eq!(env.count_notice("play.rate_limited"), 1);
	assert!(!env.has_notice("error.track_skipped"));
	assert!(!env.has_notice("error.rate_limited_stopped"));
}

#[tokio::test(start_paused = true)]
async fn prefetch_while_paused_does_not_spin() {
	/// 一時停止が明けるまでの時間。
	const PAUSED_FOR: Duration = Duration::from_secs(60);
	/// 一時停止の明けを越えて進める仮想時間 (1 秒ずつ進めて毎回譲る)。
	const WATCH_STEPS: u64 = PAUSED_FOR.as_secs() + 1;
	let env = Env::new();
	let (a, b, c) = (vid('a'), vid('b'), vid('c'));
	env.set_playlist(&[&a, &b, &c]);
	let paused = || {
		Err(ResolveError::Paused {
			retry_at: tokio::time::Instant::now() + PAUSED_FOR,
		})
	};
	// 先読みの 1 回目だけ Paused を返し、その後の解決は成功する
	env.resolver.push_results(&b, vec![paused()]);
	env.resolver.push_results(&c, vec![paused()]);
	let prefetches = |env: &Env| {
		env.resolver
			.resolve_calls()
			.into_iter()
			.filter(|(_, priority)| *priority == Priority::Prefetch)
			.count()
	};

	env.play(PLAYLIST_URL);
	wait_until("2 曲の先読み", || prefetches(&env) == 2).await;
	env.barrier().await;
	let resolves = env.resolver.resolve_calls().len();
	// 失敗として記録し、一時停止が明けた後も取り直さない (解決の呼び出しが増えない)
	for _ in 0..WATCH_STEPS {
		tokio::time::advance(Duration::from_secs(1)).await;
		settle().await;
	}
	env.barrier().await;
	assert_eq!(env.resolver.resolve_calls().len(), resolves, "空回りした");
	assert_eq!(prefetches(&env), 2);
	assert!(preloads(&env.audio).is_empty());

	// 次の曲へ進むときは通常の解決で取り直す
	end_track(&env, &a).await;
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;
	assert!(env
		.resolver
		.resolve_calls()
		.contains(&(b.clone(), Priority::Interactive)));
	assert_eq!(prefetches(&env), 2);
}

#[tokio::test]
async fn track_failure_reresolves_at_current_position() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	env.audio.set_position(FAILED_AT);

	fail_track(&env, &a).await;
	wait_until("再開", || plays(&env.audio).len() == 2).await;
	env.barrier().await;

	// キャッシュを使わずに同じ形式で取り直し、今の位置から再開する
	assert_eq!(
		env.resolver.refresh_calls(),
		vec![(a.clone(), Some(stream(&a).format_id))]
	);
	let expected = PlayRequest {
		start_at: FAILED_AT,
		..expected_request(&env, &a)
	};
	assert_eq!(last_play(&env.audio), expected);
	assert_eq!(env.count_notice("play.now_playing"), 1);
	assert!(!env.has_notice("play.pipe_fallback"));
	assert!(!env.has_notice("error.track_skipped"));

	// 今の曲でない失敗は無視する
	env.audio
		.emit(AudioEvent::TrackFailed {
			track: watapachi_bot::audio::backend::TrackId(999),
			error: AudioError::Failed("test".to_string()),
		})
		.await;
	env.barrier().await;
	assert_eq!(plays(&env.audio).len(), 2);
	assert_eq!(env.resolver.refresh_calls().len(), 1);
}

#[tokio::test]
async fn second_failure_uses_pipe_from_start_and_notifies() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	env.audio.set_position(FAILED_AT);

	fail_track(&env, &a).await;
	wait_until("1 回目の再開", || plays(&env.audio).len() == 2).await;
	env.barrier().await;
	fail_track(&env, &a).await;
	wait_until("2 回目の再開", || plays(&env.audio).len() == 3).await;
	env.barrier().await;

	// PipeInput で先頭から再生し、その旨を通知する
	let expected = PlayRequest {
		use_pipe: true,
		paused: false,
		..expected_request(&env, &a)
	};
	assert_eq!(last_play(&env.audio), expected);
	assert_eq!(titles_of(&env, "play.pipe_fallback"), vec![title(&a)]);
	assert_eq!(env.count_notice("play.now_playing"), 1);
	assert!(!env.has_notice("error.track_skipped"));
	// YouTube の曲の PipeInput の段も、今までどおり `refresh` で取り直す
	assert_eq!(env.resolver.refresh_calls().len(), 2);
	assert!(env.resolver.refresh_without_index_calls().is_empty());
}

#[tokio::test]
async fn third_failure_skips() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;

	for attempt in 1..=2 {
		fail_track(&env, &a).await;
		wait_until("再開", || {
			plays(&env.audio).iter().filter(|r| r.key == a).count() == 1 + attempt
		})
		.await;
		env.barrier().await;
	}
	fail_track(&env, &a).await;
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;

	assert_eq!(titles_of(&env, "error.track_skipped"), vec![title(&a)]);
	assert_eq!(env.playback()[0].item.key, b);
	assert_eq!(
		titles_of(&env, "play.now_playing"),
		vec![title(&a), title(&b)]
	);
}

/// ループ中に、曲に固有でない理由 (3 回目の再生の失敗) で飛ばした曲は、キューの末尾へ戻し、履歴にも残すこと。
#[tokio::test]
async fn loop_keeps_track_skipped_after_third_failure() {
	let env = Env::new();
	env.write(|c| settings::set_loop(c, guild(), true)).await;
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;

	for attempt in 1..=2 {
		fail_track(&env, &a).await;
		wait_until("再開", || {
			plays(&env.audio).iter().filter(|r| r.key == a).count() == 1 + attempt
		})
		.await;
		env.barrier().await;
	}
	fail_track(&env, &a).await;
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;

	assert_eq!(titles_of(&env, "error.track_skipped"), vec![title(&a)]);
	assert_eq!(env.queue_ids(), vec![a.clone()]);
	assert_eq!(
		env.history()
			.iter()
			.map(|entry| entry.item.key.clone())
			.collect::<Vec<_>>(),
		vec![a.clone()]
	);
}

/// ループ中でも、曲に固有の理由 (動画が無い) で飛ばした曲はキューへ戻さないこと。
#[tokio::test]
async fn loop_drops_track_skipped_for_track_specific_reason() {
	let env = Env::new();
	env.write(|c| settings::set_loop(c, guild(), true)).await;
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.resolver
		.set_result(&a, Err(worker_error(ResolveErrorCode::NotFound)));
	env.play(PLAYLIST_URL);
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;

	assert_eq!(titles_of(&env, "error.video_not_found"), vec![title(&a)]);
	assert!(env.queue_ids().is_empty());
	assert!(env.history().is_empty());
}

#[tokio::test]
async fn disconnect_rejoins_and_resumes_position() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	env.audio.set_position(LOST_AT);

	lose_connection(&env).await;
	wait_rejoined(&env, 2, 2).await;

	// 位置を保存し、切断してから同じボイスチャンネルへ接続し直し、続きから再生する
	let calls = env.audio.calls();
	let disconnect = calls.iter().position(|c| *c == AudioCall::Disconnect);
	let rejoin = calls
		.iter()
		.rposition(|c| matches!(c, AudioCall::Connect { .. }));
	assert!(disconnect.unwrap() < rejoin.unwrap());
	assert_eq!(
		calls[rejoin.unwrap()],
		AudioCall::Connect {
			guild: guild(),
			channel: voice(),
		}
	);
	let expected = PlayRequest {
		start_at: LOST_AT,
		..expected_request(&env, &a)
	};
	assert_eq!(last_play(&env.audio), expected);
	wait_until("位置の保存", || {
		env.playback()
			.first()
			.is_some_and(|s| s.position_ms == LOST_AT.as_millis() as u64)
	})
	.await;
	// 自動の回復は、上限に達するまで通知しない
	assert_eq!(env.count_notice("play.now_playing"), 1);
	assert!(!env.has_notice("control.rejoined"));
	assert!(!env.has_notice("error.rejoin_limit"));
}

#[tokio::test(start_paused = true)]
async fn unhealthy_verdict_triggers_rejoin() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	start_track(&env, &a).await;
	env.audio.set_position(LOST_AT);
	// 暗号化も未暗号化も増えない (送信なし)
	send_no_frames(&env);
	let health = &env.config.health;
	let interval = Duration::from_secs(health.check_interval_secs);
	// 猶予の間の確認と、異常が続く回数の確認
	let ticks =
		health.dave_grace_secs / health.check_interval_secs + u64::from(health.unhealthy_checks);

	for _ in 1..ticks {
		tokio::time::advance(interval).await;
		settle().await;
		env.barrier().await;
		assert_eq!(
			connects(&env.audio),
			1,
			"異常が続く回数に達するまで回復しない"
		);
	}
	tokio::time::advance(interval).await;
	wait_rejoined(&env, 2, 2).await;

	assert!(env.audio.calls().contains(&AudioCall::Disconnect));
	let expected = PlayRequest {
		start_at: LOST_AT,
		..expected_request(&env, &a)
	};
	assert_eq!(last_play(&env.audio), expected);
}

/// 入力が取得を待って止まっている間の送信なしは、接続の異常として数えず回復しないこと。
/// 待ちが終わっても送信が無ければ、そこから数えて回復すること。
#[tokio::test(start_paused = true)]
async fn no_frames_while_input_waiting_is_not_unhealthy() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	start_track(&env, &a).await;
	env.audio.set_position(LOST_AT);
	send_no_frames(&env);
	env.audio.set_input_waiting(true);
	let health = &env.config.health;
	let interval = Duration::from_secs(health.check_interval_secs);
	let ticks =
		health.dave_grace_secs / health.check_interval_secs + u64::from(health.unhealthy_checks);

	// 回復に足りる回数の 2 倍を待っても、取得の待ちの間は回復しない
	for _ in 0..ticks * 2 {
		tokio::time::advance(interval).await;
		settle().await;
		env.barrier().await;
	}
	assert_eq!(connects(&env.audio), 1, "取得の待ちの間に回復した");

	// 待ちが終わっても送信が無ければ、異常が続く回数で回復する
	// (待ちの間は標本を判定に渡さないため、待ちの後の最初の確認は基準を取るだけで数えない)
	env.audio.set_input_waiting(false);
	for _ in 0..u64::from(health.unhealthy_checks) {
		tokio::time::advance(interval).await;
		settle().await;
		env.barrier().await;
		assert_eq!(connects(&env.audio), 1);
	}
	tokio::time::advance(interval).await;
	wait_rejoined(&env, 2, 2).await;
}

#[tokio::test(start_paused = true)]
async fn health_is_not_judged_until_track_started() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	env.audio.set_position(LOST_AT);
	send_no_frames(&env);
	let health = &env.config.health;
	let interval = Duration::from_secs(health.check_interval_secs);

	// 曲の開始が届かない間 (入力の準備中) は、送信が無くても回復しない
	let waiting = START_DELAY.as_secs() / health.check_interval_secs;
	for _ in 0..waiting {
		tokio::time::advance(interval).await;
		settle().await;
		env.barrier().await;
		assert_eq!(connects(&env.audio), 1, "開始の前は判定しない");
	}

	// 開始が届いた後は、そこから猶予と異常の回数を数えて回復する
	start_track(&env, &a).await;
	let ticks =
		health.dave_grace_secs / health.check_interval_secs + u64::from(health.unhealthy_checks);
	for _ in 1..ticks {
		tokio::time::advance(interval).await;
		settle().await;
		env.barrier().await;
		assert_eq!(connects(&env.audio), 1, "猶予と異常の回数は開始から数える");
	}
	tokio::time::advance(interval).await;
	wait_rejoined(&env, 2, 2).await;
	assert!(env.audio.calls().contains(&AudioCall::Disconnect));
}

#[tokio::test(start_paused = true)]
async fn listener_return_restarts_grace() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	env.listeners(1);
	start_track(&env, &a).await;
	env.audio.set_position(LOST_AT);
	let health = &env.config.health;
	let interval = Duration::from_secs(health.check_interval_secs);
	let grace_ticks = health.dave_grace_secs / health.check_interval_secs;
	let checks = u64::from(health.unhealthy_checks);
	let tick = || async {
		tokio::time::advance(interval).await;
		settle().await;
		env.barrier().await;
	};
	// 猶予を過ぎるまで健全に送る
	for _ in 0..grace_ticks + 1 {
		tick().await;
	}

	// 一人になると鍵が無くなり、送らなかったフレームだけが増える
	env.listeners(0);
	env.audio.set_health_step(VoiceHealth {
		dave_version: Some(1),
		encrypted_frames: 0,
		plaintext_frames: 0,
		withheld_frames: 50,
	});
	for _ in 0..checks * 2 {
		tick().await;
	}
	assert_eq!(connects(&env.audio), 1, "一人の間は回復しない");

	// 聴者が戻ってから鍵が届くまでは、猶予として判定しない
	env.listeners(1);
	for _ in 0..checks + 1 {
		tick().await;
		assert_eq!(
			connects(&env.audio),
			1,
			"聴者が戻った直後の猶予の間は回復しない"
		);
	}

	// 猶予を過ぎても送らない状態が続けば回復する
	for _ in 0..grace_ticks + checks {
		tokio::time::advance(interval).await;
		settle().await;
	}
	wait_rejoined(&env, 2, 2).await;
}

#[tokio::test(start_paused = true)]
async fn auto_rejoin_limit_pauses_and_suggests_rejoin() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	let max = env.config.health.auto_rejoin_max as usize;

	for done in 1..=max {
		lose_connection(&env).await;
		wait_rejoined(&env, 1 + done, 1 + done).await;
	}
	// 上限を超えたら回復せず、一時停止して ?rejoin を案内する
	lose_connection(&env).await;
	wait_until("上限の通知", || env.has_notice("error.rejoin_limit")).await;
	env.barrier().await;
	assert_eq!(connects(&env.audio), 1 + max);
	assert_eq!(env.audio.calls().last(), Some(&AudioCall::Pause));
	assert_eq!(
		env.notice_args("error.rejoin_limit"),
		Some(vec![("prefix", env.config.bot.prefix.clone())])
	);
	env.send(GuildCommand::Resume);
	wait_until("再開の通知", || env.has_notice("control.resumed")).await;

	// 期間を過ぎた回復は数えない
	tokio::time::advance(Duration::from_secs(
		env.config.health.auto_rejoin_window_secs,
	))
	.await;
	settle().await;
	lose_connection(&env).await;
	wait_rejoined(&env, 2 + max, 2 + max).await;
	assert_eq!(env.count_notice("error.rejoin_limit"), 1);
}

#[tokio::test]
async fn manual_rejoin_ignores_limit() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	let max = env.config.health.auto_rejoin_max as usize;
	for done in 1..=max {
		lose_connection(&env).await;
		wait_rejoined(&env, 1 + done, 1 + done).await;
	}
	lose_connection(&env).await;
	wait_until("上限の通知", || env.has_notice("error.rejoin_limit")).await;
	env.barrier().await;

	env.audio.set_position(LOST_AT);
	for done in 1..=2 {
		env.send(GuildCommand::Rejoin);
		wait_rejoined(&env, 1 + max + done, 1 + max + done).await;
		assert_eq!(env.count_notice("control.rejoined"), done);
	}
	let expected = PlayRequest {
		start_at: LOST_AT,
		..expected_request(&env, &a)
	};
	assert_eq!(last_play(&env.audio), expected);
	assert_eq!(env.count_notice("error.rejoin_limit"), 1);
}

#[tokio::test]
async fn commands_during_recovering_do_not_double_join() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	play_one(&env, &a).await;
	env.audio.set_position(LOST_AT);
	env.audio.hold_connect();

	env.send(GuildCommand::Rejoin);
	wait_until("再接続の開始", || connects(&env.audio) == 2).await;
	env.barrier().await;

	// 回復中の ?rejoin、切断、操作コマンドは接続を増やさない。?p はキューへ入れるだけ
	env.send(GuildCommand::Rejoin);
	lose_connection(&env).await;
	env.send(GuildCommand::Pause);
	env.send(GuildCommand::Skip);
	env.set_videos(&[&b]);
	env.play(&watch_url(&b));
	wait_until("キューへの追加", || {
		env.queue_ids() == vec![b.clone()]
	})
	.await;
	env.barrier().await;
	assert_eq!(connects(&env.audio), 2);
	assert_eq!(env.count_notice("error.recovering"), 3);
	assert!(!env.audio.calls().contains(&AudioCall::Pause));
	assert_eq!(plays(&env.audio).len(), 1);
	assert_eq!(env.playback()[0].item.key, a);

	env.audio.release_connect();
	wait_rejoined(&env, 2, 2).await;
	let expected = PlayRequest {
		start_at: LOST_AT,
		..expected_request(&env, &a)
	};
	assert_eq!(last_play(&env.audio), expected);
	assert_eq!(env.count_notice("control.rejoined"), 1);
	assert_eq!(env.queue_ids(), vec![b]);
}

#[tokio::test]
async fn songbird_timeout_is_treated_as_disconnect() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;

	env.audio.fail_next(AudioOp::Pause, AudioError::Timeout);
	env.send(GuildCommand::Pause);
	wait_rejoined(&env, 2, 2).await;

	assert!(env.has_notice("error.audio_failed"));
	assert!(env.audio.calls().contains(&AudioCall::Disconnect));
	assert_eq!(last_play(&env.audio).key, a);
	// 回復の後は再生中として扱う
	env.send(GuildCommand::Pause);
	wait_until("一時停止の通知", || env.has_notice("control.paused")).await;

	// 再生の開始の時間切れでも、曲は飛ばさずに回復の後で同じ曲を再生する
	let env = Env::new();
	env.set_videos(&[&a]);
	env.audio.fail_next(AudioOp::Play, AudioError::Timeout);
	env.play(&watch_url(&a));
	wait_rejoined(&env, 2, 2).await;
	assert!(plays(&env.audio).iter().all(|r| r.key == a));
	assert!(!env.has_notice("error.track_skipped"));
	assert_eq!(titles_of(&env, "play.now_playing"), vec![title(&a)]);
}

#[tokio::test]
async fn kicked_disconnect_ends_session() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;

	env.audio
		.emit(AudioEvent::Disconnected {
			reason: DisconnectKind::Kicked,
		})
		.await;
	wait_until("切断の通知", || env.has_notice("control.kicked")).await;
	env.barrier().await;

	// ?leave と同じく、キューと再生状態を消して接続し直さない
	assert!(disconnected(&env.audio));
	assert_eq!(connects(&env.audio), 1);
	assert!(env.queue_ids().is_empty());
	assert!(env.playback().is_empty());
}

#[tokio::test]
async fn rejoin_when_not_connected_notifies_error() {
	let env = Env::new();
	env.send(GuildCommand::Rejoin);
	wait_until("未接続の通知", || {
		env.has_notice("error.not_connected")
	})
	.await;
	env.barrier().await;
	assert!(env.audio.calls().is_empty());
}

#[tokio::test]
async fn leave_during_recovering_cancels_rejoin() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	env.audio.hold_connect();
	env.send(GuildCommand::Rejoin);
	wait_until("再接続の開始", || connects(&env.audio) == 2).await;
	env.barrier().await;

	env.send(GuildCommand::Leave);
	wait_until("退出の通知", || env.has_notice("control.left")).await;
	env.audio.release_connect();
	env.barrier().await;
	settle().await;
	env.barrier().await;

	// 退出で再接続の処理を止めるので、保留を解いても再生しない
	assert_eq!(plays(&env.audio).len(), 1);
	assert!(env.playback().is_empty());
	assert!(!env.has_notice("control.rejoined"));
}

/// 回復で前のセッションを切断している間に退出したら、切断の後に入り直さないこと。
#[tokio::test]
async fn leave_while_recovery_disconnects_does_not_rejoin() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	env.audio.hold_disconnect();
	env.send(GuildCommand::Rejoin);
	env.barrier().await;
	settle().await;
	env.barrier().await;
	// 前のセッションの切断を保留しているため、まだ接続し直していない
	assert_eq!(connects(&env.audio), 1);

	env.send(GuildCommand::Leave);
	wait_until("退出の通知", || env.has_notice("control.left")).await;
	env.audio.release_disconnect();
	env.barrier().await;
	settle().await;
	env.barrier().await;

	assert_eq!(connects(&env.audio), 1, "退出の後に入り直した");
	assert_eq!(plays(&env.audio).len(), 1);
	assert!(!env.has_notice("control.rejoined"));
}

fn pauses(audio: &FakeAudio) -> usize {
	count_calls(audio, |c| *c == AudioCall::Pause)
}

#[tokio::test(start_paused = true)]
async fn rate_limit_wait_survives_recovery() {
	let env = Env::new();
	let a = vid('a');
	env.set_playlist(&[&a]);
	env.resolver
		.push_results(&a, vec![Err(worker_error(ResolveErrorCode::RateLimited))]);
	env.play(PLAYLIST_URL);
	wait_until("待機の通知", || env.has_notice("play.rate_limited")).await;
	env.barrier().await;

	// 待ちの間に回復しても、再接続の直後に解決し直さない
	env.send(GuildCommand::Rejoin);
	wait_until("再接続", || env.has_notice("control.rejoined")).await;
	env.barrier().await;
	assert_eq!(connects(&env.audio), 2);
	assert_eq!(env.resolver.resolve_count(&a), 1);

	// 残りの待ち時間を守ってからやり直す
	let delay = backoff(&env, 1);
	tokio::time::advance(delay - JUST_BEFORE).await;
	settle().await;
	env.barrier().await;
	assert_eq!(
		env.resolver.resolve_count(&a),
		1,
		"待ち時間の前にやり直さない"
	);
	tokio::time::advance(JUST_BEFORE).await;
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	assert_eq!(env.resolver.resolve_count(&a), 2);
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &a)]);
}

#[tokio::test]
async fn auto_recovery_keeps_paused() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	env.send(GuildCommand::Pause);
	wait_until("一時停止の通知", || env.has_notice("control.paused")).await;
	env.audio.set_position(LOST_AT);

	lose_connection(&env).await;
	wait_rejoined(&env, 2, 2).await;

	// 続きの位置で、一時停止のまま作り直す (始めてから止めない)。一時停止中として保存する
	let expected = PlayRequest {
		start_at: LOST_AT,
		paused: true,
		..expected_request(&env, &a)
	};
	assert_eq!(last_play(&env.audio), expected);
	assert_eq!(pauses(&env.audio), 1);
	wait_until("位置の保存", || {
		env.playback()
			.first()
			.is_some_and(|s| s.position_ms == LOST_AT.as_millis() as u64 && s.paused)
	})
	.await;
	assert_eq!(env.count_notice("play.now_playing"), 1);
	assert_eq!(env.count_notice("control.paused"), 1);

	// 一時停止中として扱う
	env.send(GuildCommand::Resume);
	wait_until("再開の通知", || env.has_notice("control.resumed")).await;
}

#[tokio::test]
async fn track_failure_while_paused_stays_paused() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	env.send(GuildCommand::Pause);
	wait_until("一時停止の通知", || env.has_notice("control.paused")).await;
	env.audio.set_position(FAILED_AT);

	fail_track(&env, &a).await;
	wait_until("作り直し", || plays(&env.audio).len() == 2).await;
	env.barrier().await;

	assert_eq!(last_play(&env.audio).start_at, FAILED_AT);
	assert!(
		last_play(&env.audio).paused,
		"一時停止のまま作り直していない"
	);
	assert_eq!(pauses(&env.audio), 1);
	env.send(GuildCommand::Resume);
	wait_until("再開の通知", || env.has_notice("control.resumed")).await;
}

#[tokio::test]
async fn manual_rejoin_while_paused_resumes() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	env.send(GuildCommand::Pause);
	wait_until("一時停止の通知", || env.has_notice("control.paused")).await;
	env.audio.set_position(LOST_AT);

	// ?rejoin は一時停止中でも続きから再生する
	env.send(GuildCommand::Rejoin);
	wait_rejoined(&env, 2, 2).await;
	assert_eq!(last_play(&env.audio).start_at, LOST_AT);
	assert_eq!(pauses(&env.audio), 1);
	env.send(GuildCommand::Pause);
	wait_until("2 回目の一時停止", || {
		env.count_notice("control.paused") == 2
	})
	.await;
}

/// 時間を止めた試験で、条件が成り立つまで仮想時間を少しずつ進める。
/// - やり直しの待ち (倍々で最大 `rate_limit_backoff_max_secs`) をまたぐため、1 秒ずつ進めて毎回譲る
/// - DB の書き込みは実時間の別スレッドで動くため、進める前に `env.barrier()` でアクターの処理の終わりを待つ
/// - 呼び方: `advance_until(&env, "説明", || started(&env.audio, &track)).await;`
async fn advance_until(env: &Env, what: &str, mut cond: impl FnMut() -> bool) {
	const STEP: Duration = Duration::from_secs(1);
	const ROUNDS: u32 = 3600;
	for _ in 0..ROUNDS {
		if cond() {
			return;
		}
		env.barrier().await;
		tokio::time::advance(STEP).await;
		settle().await;
	}
	panic!("仮想時間を進めても待ち切れません: {what}");
}

/// 利用者向けのエラーの通知 (目印の `error.not_in_voice` を除く) の数。
fn error_notices(env: &Env) -> usize {
	env.notice_keys()
		.into_iter()
		.filter(|key| key.starts_with("error.") && *key != "error.not_in_voice")
		.count()
}

#[tokio::test(start_paused = true)]
async fn dead_pool_stops_after_skip_streak_limit() {
	let env = Env::new();
	let ids: Vec<TrackKey> = "abcdefg".chars().map(vid).collect();
	env.set_playlist(&ids.iter().collect::<Vec<_>>());
	// 起動できるワーカーが無いプールは、すぐ Unavailable を返し続ける
	for id in &ids {
		env.resolver.set_result(id, Err(ResolveError::Unavailable));
	}
	let limit = env.config.playback.skip_streak_limit as usize;
	let retries = env.config.worker.max_retries as usize;

	env.play(PLAYLIST_URL);
	advance_until(&env, "再生の停止の案内", || {
		env.has_notice("error.fetch_stopped")
	})
	.await;
	env.barrier().await;

	// 上限の 1 つ手前までは通常どおり飛ばし、上限の曲は飛ばさずにキューの先頭へ戻す
	let skipped: Vec<String> = ids[..limit - 1].iter().map(title).collect();
	assert_eq!(titles_of(&env, "error.track_skipped"), skipped);
	assert_eq!(env.queue_ids(), ids[limit - 1..].to_vec());
	assert!(env.playback().is_empty());
	assert!(disconnected(&env.audio));
	assert!(plays(&env.audio).is_empty());
	for id in &ids[..limit] {
		assert_eq!(env.resolver.resolve_count(id), 1 + retries, "{id:?}");
	}
	assert_eq!(env.resolver.resolve_count(&ids[limit]), 0);
	assert_eq!(
		env.notice_args("error.fetch_stopped"),
		Some(vec![("prefix", env.config.bot.prefix.clone())])
	);

	// 止めた後は解決も通知も増えない
	let errors = error_notices(&env);
	assert_eq!(errors, limit);
	for _ in 0..3 {
		tokio::time::advance(Duration::from_secs(
			env.config.worker.rate_limit_backoff_max_secs,
		))
		.await;
		settle().await;
	}
	env.barrier().await;
	assert_eq!(error_notices(&env), errors);
	assert_eq!(env.count_notice("error.fetch_stopped"), 1);
	assert_eq!(env.resolver.resolve_count(&ids[limit]), 0);
}

/// 曲が最後まで流れる (`TrackEnded`) と、曲に固有でない飛ばしの連続を数え直すこと。
#[tokio::test(start_paused = true)]
async fn skip_streak_resets_when_a_track_ends() {
	let env = Env::new();
	let limit = env.config.playback.skip_streak_limit as usize;
	// 上限の 1 つ手前まで失敗し、1 曲再生し、また上限の 1 つ手前まで失敗する
	let failing_before: Vec<TrackKey> = (0..limit - 1)
		.map(|n| vid(char::from(b'a' + n as u8)))
		.collect();
	let playing = vid('p');
	let failing_after: Vec<TrackKey> = (0..limit - 1)
		.map(|n| vid(char::from(b'q' + n as u8)))
		.collect();
	let mut ids = failing_before.clone();
	ids.push(playing.clone());
	ids.extend(failing_after.iter().cloned());
	env.set_playlist(&ids.iter().collect::<Vec<_>>());
	for id in failing_before.iter().chain(&failing_after) {
		env.resolver.set_result(id, Err(ResolveError::WorkerDied));
	}

	env.play(PLAYLIST_URL);
	advance_until(&env, "間の曲の再生", || started(&env.audio, &playing)).await;
	env.barrier().await;
	end_track(&env, &playing).await;
	advance_until(&env, "キューを使い切った退出", || {
		disconnected(&env.audio)
	})
	.await;
	env.barrier().await;

	// 曲が最後まで流れると数え直すため、後半の失敗では止めずに飛ばし切る
	assert!(!env.has_notice("error.fetch_stopped"));
	let skipped: Vec<String> = failing_before
		.iter()
		.chain(&failing_after)
		.map(title)
		.collect();
	assert_eq!(titles_of(&env, "error.track_skipped"), skipped);
	assert!(env.queue_ids().is_empty());
}

/// 再生を始めた回数 (`play` と、準備済みの曲の `start_preloaded`) を返す。
///
/// # 例
/// `let before = starts(&env.audio);`
fn starts(audio: &FakeAudio) -> usize {
	count_calls(audio, |c| {
		matches!(c, AudioCall::Play(_) | AudioCall::StartPreloaded(_))
	})
}

/// 今の曲を、開始 (`TrackStarted`) を知らせてから 3 回失敗させる (取り直し、PipeInput、飛ばし)。
/// - 1 回目だけ、開始から `played` だけ仮想時間を進めてから失敗させる。健全性の確認が走るよう 1 秒ずつ進めて毎回譲る
/// - 1 回目と 2 回目の後は、作り直した曲の再生まで待つ。3 回目の後は待たない (次の曲か停止かは呼び出し側が見る)
/// - 引数: `id` は今の曲、`played` は 1 回目の失敗の前に流す時間 (秒の単位で進める)
///
/// # 例
/// `fail_three_times(&env, &a, Duration::ZERO).await;`
async fn fail_three_times(env: &Env, id: &TrackKey, played: Duration) {
	const STEP: Duration = Duration::from_secs(1);
	for attempt in 1..=3 {
		let before = starts(&env.audio);
		start_track(env, id).await;
		if attempt == 1 {
			for _ in 0..played.as_secs() {
				tokio::time::advance(STEP).await;
				settle().await;
			}
			env.barrier().await;
		}
		fail_track(env, id).await;
		if attempt < 3 {
			wait_until("作り直した曲の再生", || {
				starts(&env.audio) > before
			})
			.await;
			env.barrier().await;
		}
	}
}

/// 最後に再生を始めた曲 (`play`、または準備済みの曲の `start_preloaded`)。
/// - 偽実装は `TrackId` を `play` と `preload` の順に 1 から払い出す
/// - 戻り値: 曲のキー。まだ何も始めていなければ None
///
/// # 例
/// `assert_eq!(last_started(&env.audio), Some(vid('a')));`
fn last_started(audio: &FakeAudio) -> Option<TrackKey> {
	let mut issued: Vec<TrackKey> = Vec::new();
	let mut last = None;
	for call in audio.calls() {
		match call {
			AudioCall::Play(request) => {
				issued.push(request.key.clone());
				last = Some(request.key);
			}
			AudioCall::Preload(request) => issued.push(request.key),
			AudioCall::StartPreloaded(track) => {
				last = usize::try_from(track.0)
					.ok()
					.and_then(|n| n.checked_sub(1))
					.and_then(|index| issued.get(index).cloned());
			}
			_ => {}
		}
	}
	last
}

/// 次の曲の再生か、再生の停止の案内まで待つ。
/// - 引数: `before` は待つ前の再生を始めた回数 (`starts`)。これを超えたら次の曲が始まったとみなす
///
/// # 例
/// `wait_next_or_halt(&env, starts(&env.audio)).await;`
async fn wait_next_or_halt(env: &Env, before: usize) {
	wait_until("次の曲の再生か再生の停止", || {
		starts(&env.audio) > before || env.has_notice("error.fetch_stopped")
	})
	.await;
	env.barrier().await;
}

/// 再生が始まった直後に失敗する曲 (取得の不調) が続いたら、`skip_streak_limit` で再生を止めること。
/// - 各曲は `play` に成功し、開始 (`TrackStarted`) の直後に 3 回失敗する (取り直し、PipeInput、飛ばし)
/// - 再生が始まっただけでは連続を数え直さない。上限の曲は飛ばさずにキューの先頭へ戻す
#[tokio::test(start_paused = true)]
async fn playback_failures_right_after_start_stop_at_streak_limit() {
	const LIMIT: u32 = 3;
	let env = Env::with_config(|c| c.playback.skip_streak_limit = LIMIT);
	let ids: Vec<TrackKey> = "abc".chars().map(vid).collect();
	assert_eq!(ids.len(), LIMIT as usize);
	env.set_playlist(&ids.iter().collect::<Vec<_>>());
	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &ids[0])).await;
	env.barrier().await;

	for (n, id) in ids.iter().enumerate() {
		fail_three_times(&env, id, Duration::ZERO).await;
		if let Some(next) = ids.get(n + 1) {
			wait_until("次の曲の再生", || started(&env.audio, next)).await;
			env.barrier().await;
		}
	}
	wait_until("再生の停止の案内", || {
		env.has_notice("error.fetch_stopped")
	})
	.await;
	env.barrier().await;

	let skipped: Vec<String> = ids[..ids.len() - 1].iter().map(title).collect();
	assert_eq!(titles_of(&env, "error.track_skipped"), skipped);
	assert_eq!(env.queue_ids(), vec![ids[ids.len() - 1].clone()]);
	assert!(env.playback().is_empty());
	assert!(disconnected(&env.audio));
	assert_eq!(env.count_notice("error.fetch_stopped"), 1);
}

/// 曲が開始から `skip_streak_reset_secs` 秒流れると、曲に固有でない飛ばしの連続を数え直すこと。
/// - 解決の失敗で上限の 1 つ手前まで飛ばし、次の曲を流してから 3 回失敗させる
/// - 流した時間が数え直す秒数に届かなければ止まり (上限の曲をキューの先頭へ戻す)、届けば飛ばして次の曲へ進む
#[tokio::test(start_paused = true)]
async fn track_that_played_long_enough_resets_streak() {
	const LIMIT: u32 = 3;
	let reset = Env::new().config.playback.skip_streak_reset_secs;
	// (流す秒数, 止まるか)
	let cases = [(reset - 1, true), (reset + 1, false)];
	for (played, halts) in cases {
		let env = Env::with_config(|c| c.playback.skip_streak_limit = LIMIT);
		let failing = [vid('x'), vid('y')];
		assert_eq!(failing.len(), LIMIT as usize - 1);
		let (long, next) = (vid('p'), vid('q'));
		env.set_playlist(&[&failing[0], &failing[1], &long, &next]);
		for id in &failing {
			env.resolver.set_result(id, Err(ResolveError::WorkerDied));
		}

		env.play(PLAYLIST_URL);
		advance_until(&env, "流す曲の再生", || started(&env.audio, &long)).await;
		env.barrier().await;
		let before = starts(&env.audio);
		fail_three_times(&env, &long, Duration::from_secs(played)).await;
		wait_next_or_halt(&env, before + 2).await;

		assert_eq!(env.has_notice("error.fetch_stopped"), halts, "{played} 秒");
		if halts {
			assert_eq!(
				env.queue_ids(),
				vec![long.clone(), next.clone()],
				"{played} 秒"
			);
			assert!(!started(&env.audio, &next), "{played} 秒");
		} else {
			assert!(started(&env.audio, &next), "{played} 秒");
			let skipped: Vec<String> = failing.iter().chain([&long]).map(title).collect();
			assert_eq!(
				titles_of(&env, "error.track_skipped"),
				skipped,
				"{played} 秒"
			);
		}
	}
}

/// 利用者が今の曲を替える (`?skip`、`?pnow`) と、曲に固有でない飛ばしの連続を数え直すこと。
/// - 解決の失敗で上限の 1 つ手前まで飛ばし、次の曲の再生中にコマンドを送る
/// - 替えた先の曲が開始の直後に 3 回失敗しても止めずに飛ばし、その次の曲を始める
///   (`?skip` は残りのキューの次の曲、`?pnow` は次に回した元の曲)
#[tokio::test(start_paused = true)]
async fn user_skip_resets_streak() {
	const LIMIT: u32 = 3;
	let (playing, chosen, rest) = (vid('p'), vid('q'), vid('r'));
	// (コマンド, 替えた先の曲の次に始まる曲)
	let cases = [
		(GuildCommand::Skip, rest.clone()),
		(GuildCommand::PlayNow { index: 1 }, playing.clone()),
	];
	for (command, after) in cases {
		let label = format!("{command:?}");
		let env = Env::with_config(|c| c.playback.skip_streak_limit = LIMIT);
		let failing = [vid('x'), vid('y')];
		assert_eq!(failing.len(), LIMIT as usize - 1);
		env.set_playlist(&[&failing[0], &failing[1], &playing, &chosen, &rest]);
		for id in &failing {
			env.resolver.set_result(id, Err(ResolveError::WorkerDied));
		}

		env.play(PLAYLIST_URL);
		advance_until(&env, "替える前の曲の再生", || {
			started(&env.audio, &playing)
		})
		.await;
		env.barrier().await;
		start_track(&env, &playing).await;
		let before = starts(&env.audio);
		env.send(command);
		wait_until("替えた先の曲の再生", || {
			started(&env.audio, &chosen)
		})
		.await;
		env.barrier().await;
		assert_eq!(starts(&env.audio), before + 1, "{label}");
		fail_three_times(&env, &chosen, Duration::ZERO).await;
		wait_next_or_halt(&env, before + 3).await;

		assert!(!env.has_notice("error.fetch_stopped"), "{label}");
		assert_eq!(last_started(&env.audio), Some(after), "{label}");
	}
}

/// 再接続の失敗の後の状態を確かめる。キューを残し、今の曲を先頭へ戻し、再生状態を消して退出している。
fn assert_left_keeping_queue(env: &Env, expected_queue: &[TrackKey]) {
	assert_eq!(env.queue_ids(), expected_queue.to_vec());
	assert!(env.playback().is_empty());
	assert_eq!(
		env.notice_args("error.rejoin_failed"),
		Some(vec![("prefix", env.config.bot.prefix.clone())])
	);
	let channel = env
		.notices()
		.into_iter()
		.find(|(_, n)| n.key == "error.rejoin_failed")
		.map(|(channel, _)| channel);
	assert_eq!(channel, Some(text()));
}

#[tokio::test]
async fn failed_auto_rejoin_keeps_queue() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;

	env.audio
		.fail_next(AudioOp::Connect, AudioError::Failed("test".to_string()));
	lose_connection(&env).await;
	wait_until("再接続の失敗の通知", || {
		env.has_notice("error.rejoin_failed")
	})
	.await;
	env.barrier().await;
	assert_left_keeping_queue(&env, &[a.clone(), b.clone()]);
	assert_eq!(connects(&env.audio), 2);

	// 次の ?p で、戻した曲から再生する
	let c = vid('c');
	env.set_videos(&[&c]);
	env.play(&watch_url(&c));
	wait_until("戻した曲の再生", || {
		plays(&env.audio).iter().filter(|r| r.key == a).count() == 2
	})
	.await;
}

#[tokio::test]
async fn failed_manual_rejoin_keeps_queue() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;

	env.audio
		.fail_next(AudioOp::Connect, AudioError::Failed("test".to_string()));
	env.send(GuildCommand::Rejoin);
	wait_until("再接続の失敗の通知", || {
		env.has_notice("error.rejoin_failed")
	})
	.await;
	env.barrier().await;
	assert_left_keeping_queue(&env, &[a.clone(), b.clone()]);
	assert!(!env.has_notice("control.rejoined"));
}

/// 自動の回復の上限で一時停止した後の `?rejoin` は、応答しないセッションへ位置を問い合わせないこと。
///
/// - 問い合わせると、壊れたセッションでは `voice.call_timeout_secs` まで応答しない
/// - 位置は一時停止したときの見積もりを使う。再接続の後のセッションには問い合わせる
#[tokio::test]
async fn rejoin_after_limit_does_not_query_broken_session() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	let max = env.config.health.auto_rejoin_max as usize;
	for done in 1..=max {
		lose_connection(&env).await;
		wait_rejoined(&env, 1 + done, 1 + done).await;
	}
	lose_connection(&env).await;
	wait_until("上限の通知", || env.has_notice("error.rejoin_limit")).await;
	env.barrier().await;

	env.audio.set_position(LOST_AT);
	let positions = count_calls(&env.audio, |c| *c == AudioCall::Position);
	env.send(GuildCommand::Rejoin);
	wait_rejoined(&env, 2 + max, 2 + max).await;
	assert_eq!(
		count_calls(&env.audio, |c| *c == AudioCall::Position),
		positions,
		"壊れたセッションへ位置を問い合わせた"
	);
	assert!(last_play(&env.audio).start_at < LOST_AT);
	// 切断してから接続し直す (同じタスクで順に行う)
	let calls = env.audio.calls();
	let disconnect = calls.iter().rposition(|c| *c == AudioCall::Disconnect);
	let rejoin = calls
		.iter()
		.rposition(|c| matches!(c, AudioCall::Connect { .. }));
	assert!(disconnect.unwrap() < rejoin.unwrap());

	// 再接続の後のセッションには問い合わせる
	env.send(GuildCommand::Rejoin);
	wait_rejoined(&env, 3 + max, 3 + max).await;
	assert_eq!(last_play(&env.audio).start_at, LOST_AT);
}

/// `?move` の後は、健全性の猶予を移動した時刻から数え直すこと。
///
/// - 移動先では送信の暗号化が始め直されるため、曲の開始から猶予を過ぎていても、移動の直後は判定しない
#[tokio::test(start_paused = true)]
async fn move_restarts_health_grace() {
	let env = Env::new();
	let a = vid('a');
	play_one(&env, &a).await;
	start_track(&env, &a).await;
	let health = &env.config.health;
	let interval = Duration::from_secs(health.check_interval_secs);
	let grace_ticks = health.dave_grace_secs / health.check_interval_secs;
	// 曲の開始からの猶予を、健全な送信のまま過ぎる
	for _ in 0..=grace_ticks {
		tokio::time::advance(interval).await;
		settle().await;
		env.barrier().await;
	}
	assert_eq!(connects(&env.audio), 1);

	let moved_to = ChannelId::new(VOICE + 1);
	env.send_from(GuildCommand::Move, Some(moved_to));
	wait_until("移動の通知", || env.has_notice("control.moved")).await;
	env.barrier().await;
	send_no_frames(&env);
	let ticks = grace_ticks + u64::from(health.unhealthy_checks);
	for _ in 1..ticks {
		tokio::time::advance(interval).await;
		settle().await;
		env.barrier().await;
		assert_eq!(connects(&env.audio), 1, "猶予と異常の回数は移動から数える");
	}
	tokio::time::advance(interval).await;
	wait_until("移動先への再接続", || connects(&env.audio) == 2).await;
	assert_eq!(
		env.audio
			.calls()
			.into_iter()
			.rfind(|c| matches!(c, AudioCall::Connect { .. })),
		Some(AudioCall::Connect {
			guild: guild(),
			channel: moved_to,
		})
	);
}

/// 残りの曲がどれも飛ばされてキューが空になると、飛ばしの通知の後に再生の終了を通知すること。
#[tokio::test]
async fn skipped_last_track_notifies_completed() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.resolver
		.set_result(&b, Err(worker_error(ResolveErrorCode::NotFound)));

	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	end_track(&env, &a).await;
	wait_until("退出", || disconnected(&env.audio)).await;
	wait_until("再生の終了の通知", || {
		env.has_notice("play.completed")
	})
	.await;

	let keys = env.notice_keys();
	let skipped = keys
		.iter()
		.position(|k| *k == "error.video_not_found")
		.unwrap();
	let completed = keys.iter().position(|k| *k == "play.completed").unwrap();
	assert!(skipped < completed);
	assert!(!started(&env.audio, &b));
}

#[tokio::test]
async fn rejoin_denied_uses_rejoin_failed() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;

	env.access.set(AccessVerdict::Denied(Denial::Full));
	env.send(GuildCommand::Rejoin);
	wait_until("再接続の失敗の通知", || {
		env.has_notice("error.rejoin_failed")
	})
	.await;
	env.barrier().await;
	assert_left_keeping_queue(&env, &[a.clone(), b.clone()]);
	assert!(!env.has_notice("error.voice_full"));
	// 確認と参加は同時に始め、断られた参加の接続は使わずに切断する
	assert_eq!(connects(&env.audio), 2);
	assert_eq!(plays(&env.audio).len(), 1, "断られた参加の接続で再生しない");
	wait_until("断られた参加の接続の切断", || {
		env.audio.calls().last() == Some(&AudioCall::Disconnect)
	})
	.await;
}

/// 試験の添付の識別子 (`discord:10/20/<n>`)。
fn attachment_key(n: u64) -> TrackKey {
	TrackKey::attachment(Id::new(10), Id::new(20), Id::new(n))
}

/// 試験の音声ファイルの直リンクの識別子。
fn direct_key(name: &str) -> TrackKey {
	TrackKey(format!("https://files.example/{name}.mp3"))
}

/// 消えた添付は、理由を曲名付きで知らせて飛ばし、次の曲を鳴らすこと。やり直さない。
#[tokio::test]
async fn gone_attachment_is_skipped_and_the_next_track_plays() {
	let env = Env::new();
	let (a, b) = (attachment_key(1), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.resolver
		.set_result(&a, Err(worker_error(ResolveErrorCode::AttachmentGone)));

	env.play(PLAYLIST_URL);
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;

	assert_eq!(titles_of(&env, "error.attachment_gone"), vec![title(&a)]);
	assert_eq!(env.resolver.resolve_count(&a), 1, "やり直さない");
	assert!(!started(&env.audio, &a));
	assert!(!env.has_notice("error.track_skipped"));
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &b)]);
}

/// ループ中に、取り直す権限の無い添付が `skip_streak_limit` を超えて続いても、再生を止めないこと。
#[tokio::test]
async fn expired_attachments_without_permission_do_not_halt_the_loop() {
	let env = Env::new();
	env.write(|c| settings::set_loop(c, guild(), true)).await;
	let count = u64::from(env.config.playback.skip_streak_limit) + 1;
	let expired: Vec<TrackKey> = (1..=count).map(attachment_key).collect();
	let b = vid('b');
	let mut entries: Vec<&TrackKey> = expired.iter().collect();
	entries.push(&b);
	env.set_playlist(&entries);
	for key in &expired {
		env.resolver.set_result(
			key,
			Err(worker_error(ResolveErrorCode::NoHistoryPermission)),
		);
	}

	env.play(PLAYLIST_URL);
	wait_until("最後の曲の再生", || started(&env.audio, &b)).await;
	env.barrier().await;

	assert_eq!(
		titles_of(&env, "error.attachment_expired_no_permission"),
		expired.iter().map(title).collect::<Vec<_>>()
	);
	assert!(!env.has_notice("error.fetch_stopped"), "再生を止めない");
	assert!(!disconnected(&env.audio));
	for key in &expired {
		assert_eq!(env.resolver.resolve_count(key), 1, "やり直さない");
	}
}

/// 設定で無効にした後にキューに残った添付と直リンクの曲は、やり直さずに
/// `error.direct_disabled_skipped` を曲名付きで知らせて飛ばすこと (URL の確認を促す文面にしない)。
#[tokio::test]
async fn disabled_attachment_and_direct_tracks_skip_with_their_own_notice() {
	let env = Env::new();
	let cases = [attachment_key(3), direct_key("off")];
	let last = vid('e');
	let mut entries: Vec<&TrackKey> = cases.iter().collect();
	entries.push(&last);
	env.set_playlist(&entries);
	for key in &cases {
		env.resolver
			.set_result(key, Err(worker_error(ResolveErrorCode::DirectDisabled)));
	}

	env.play(PLAYLIST_URL);
	wait_until("最後の曲の再生", || started(&env.audio, &last)).await;
	env.barrier().await;

	assert_eq!(
		titles_of(&env, "error.direct_disabled_skipped"),
		cases.iter().map(title).collect::<Vec<_>>()
	);
	for key in &cases {
		assert_eq!(env.resolver.resolve_count(key), 1, "{key:?}");
	}
	assert!(!env.has_notice("error.direct_skipped"));
	assert!(!env.has_notice("error.track_skipped"));
	assert!(!env.has_notice("error.fetch_stopped"));
}

/// 直リンクの曲の 2 回目の失敗では PipeInput を使わずに飛ばすこと。
#[tokio::test]
async fn direct_track_failures_never_use_the_pipe() {
	let env = Env::new();
	let (d, b) = (direct_key("song"), vid('b'));
	env.set_playlist(&[&d, &b]);
	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &d)).await;
	env.barrier().await;

	fail_track(&env, &d).await;
	wait_until("1 回目の再開", || {
		plays(&env.audio).iter().filter(|r| r.key == d).count() == 2
	})
	.await;
	env.barrier().await;
	fail_track(&env, &d).await;
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;

	assert!(!env.has_notice("play.pipe_fallback"));
	assert!(
		plays(&env.audio).iter().all(|r| !r.use_pipe),
		"PipeInput の再生を頼まない"
	);
	assert_eq!(plays(&env.audio).iter().filter(|r| r.key == d).count(), 2);
	assert_eq!(titles_of(&env, "error.track_skipped"), vec![title(&d)]);
}

/// 添付の曲の 2 回目の失敗でも PipeInput を使わずに飛ばすこと。
#[tokio::test]
async fn attachment_track_failures_never_use_the_pipe() {
	let env = Env::new();
	let (a, b) = (attachment_key(7), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;

	fail_track(&env, &a).await;
	wait_until("1 回目の再開", || {
		plays(&env.audio).iter().filter(|r| r.key == a).count() == 2
	})
	.await;
	env.barrier().await;
	fail_track(&env, &a).await;
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;

	assert!(!env.has_notice("play.pipe_fallback"));
	assert!(plays(&env.audio).iter().all(|r| !r.use_pipe));
	assert_eq!(titles_of(&env, "error.track_skipped"), vec![title(&a)]);
}

/// 直リンクの解決の失敗 (音声でない、Range に非対応、断るアドレス、届かない) は、やり直さずに
/// `error.direct_skipped` を曲名付きで知らせて飛ばすこと。
#[tokio::test]
async fn direct_resolve_failures_skip_without_retry() {
	let env = Env::new();
	let cases = [
		(direct_key("a"), ResolveErrorCode::NotAudio),
		(direct_key("b"), ResolveErrorCode::NoRange),
		(direct_key("c"), ResolveErrorCode::Blocked),
		(direct_key("d"), ResolveErrorCode::DirectUnreachable),
	];
	let last = vid('e');
	let mut entries: Vec<&TrackKey> = cases.iter().map(|(key, _)| key).collect();
	entries.push(&last);
	env.set_playlist(&entries);
	for (key, code) in &cases {
		env.resolver.set_result(key, Err(worker_error(*code)));
	}

	env.play(PLAYLIST_URL);
	wait_until("最後の曲の再生", || started(&env.audio, &last)).await;
	env.barrier().await;

	assert_eq!(
		titles_of(&env, "error.direct_skipped"),
		cases.iter().map(|(key, _)| title(key)).collect::<Vec<_>>()
	);
	for (key, code) in &cases {
		assert_eq!(env.resolver.resolve_count(key), 1, "{code:?}");
	}
	assert!(!env.has_notice("error.track_skipped"));
	assert!(!env.has_notice("error.fetch_stopped"));
}

/// 試験のニコニコ動画の曲。
fn nico_key(id: &str) -> TrackKey {
	TrackKey(format!("https://www.nicovideo.jp/watch/{id}"))
}

/// キューに残ったニコニコ動画の曲の解決が `NiconicoDisabled` (無効にした後) なら、やり直さずに
/// `error.niconico_disabled_skipped` を曲名付きで知らせて飛ばし、次の曲を再生すること。
///
/// - この試験が見るのは、`NiconicoDisabled` の解決結果のアクターでの扱い (偽の解決器がそのコードを返す)。
///   `niconico.enabled = false` で解決器が断ること自体は tests/niconico_resolver.rs で確かめる
#[tokio::test]
async fn niconico_disabled_skips_queued() {
	let env = Env::new();
	let cases = [nico_key("sm1"), nico_key("so2")];
	let last = vid('e');
	let mut entries: Vec<&TrackKey> = cases.iter().collect();
	entries.push(&last);
	env.set_playlist(&entries);
	for key in &cases {
		env.resolver
			.set_result(key, Err(worker_error(ResolveErrorCode::NiconicoDisabled)));
	}

	env.play(PLAYLIST_URL);
	wait_until("最後の曲の再生", || started(&env.audio, &last)).await;
	env.barrier().await;

	assert_eq!(
		titles_of(&env, "error.niconico_disabled_skipped"),
		cases.iter().map(title).collect::<Vec<_>>()
	);
	for key in &cases {
		assert_eq!(env.resolver.resolve_count(key), 1, "{key:?}");
	}
	assert!(!env.has_notice("error.track_skipped"));
	assert!(!env.has_notice("error.fetch_stopped"));
}

/// 解決が `Paid` (有料・会員限定) のニコニコ動画の曲は、やり直さずに `error.video_paid` を曲名付きで知らせて飛ばし、
/// 次の曲を再生すること。
#[tokio::test]
async fn niconico_paid_track_is_skipped() {
	let env = Env::new();
	let paid = nico_key("so3");
	let next = vid('f');
	env.set_playlist(&[&paid, &next]);
	env.resolver
		.set_result(&paid, Err(worker_error(ResolveErrorCode::Paid)));

	env.play(PLAYLIST_URL);
	wait_until("次の曲の再生", || started(&env.audio, &next)).await;
	env.barrier().await;

	assert_eq!(titles_of(&env, "error.video_paid"), vec![title(&paid)]);
	assert_eq!(env.resolver.resolve_count(&paid), 1, "やり直さない");
	assert!(!env.has_notice("error.track_skipped"));
	assert!(!env.has_notice("error.fetch_stopped"));
}

/// 利用者向けのエラーの通知のキーを順に返す (目印の `error.not_in_voice` を除く)。
fn error_keys(env: &Env) -> Vec<&'static str> {
	env.notice_keys()
		.into_iter()
		.filter(|key| key.starts_with("error.") && *key != "error.not_in_voice")
		.collect()
}

/// 解決の処理が panic すると、結果が `Unavailable` のときと同じく扱い (やり直しを使い切ったら
/// `error.track_skipped` で飛ばす)、アクターは止まらずに次の曲と次のコマンドへ進むこと。
///
/// - 2 曲目は先読み (`Prefetch`) と再生の直前の解決 (`Resolve`) の両方で panic させる
/// - やり直しの待ちを挟まずに飛ばしまで進めるため、やり直しの回数は 0 にする
/// - 同じ流れを、解決が `Unavailable` を返す場合と比べる
#[tokio::test]
async fn resolver_panic_is_treated_as_unavailable() {
	/// 2 曲目が panic するときと、`Unavailable` を返すときの流れ。
	#[derive(Debug, Clone, Copy)]
	enum Case {
		Panic,
		Unavailable,
	}
	let mut outcomes = Vec::new();
	for case in [Case::Panic, Case::Unavailable] {
		let env = Env::with_config(|c| c.worker.max_retries = 0);
		let (a, b, c) = (vid('a'), vid('b'), vid('c'));
		env.set_playlist(&[&a, &b, &c]);
		match case {
			Case::Panic => {
				env.resolver.panic_next(&b);
				env.resolver.panic_next(&b);
			}
			Case::Unavailable => env.resolver.set_result(&b, Err(ResolveError::Unavailable)),
		}

		env.play(PLAYLIST_URL);
		wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
		wait_until("2 曲目の先読み", || {
			env.resolver
				.resolve_calls()
				.contains(&(b.clone(), Priority::Prefetch))
		})
		.await;
		env.barrier().await;
		end_track(&env, &a).await;
		wait_until("3 曲目の再生", || started(&env.audio, &c)).await;
		env.barrier().await;

		assert_eq!(
			titles_of(&env, "error.track_skipped"),
			vec![title(&b)],
			"{case:?}"
		);
		assert!(!started(&env.audio, &b), "{case:?}");
		let b_calls: Vec<Priority> = env
			.resolver
			.resolve_calls()
			.into_iter()
			.filter(|(id, _)| *id == b)
			.map(|(_, priority)| priority)
			.collect();
		assert_eq!(
			b_calls,
			vec![Priority::Prefetch, Priority::Interactive],
			"{case:?}"
		);
		assert!(!disconnected(&env.audio), "{case:?}");

		// アクターは止まらず、次のコマンドに応える
		env.send(GuildCommand::Pause);
		wait_until("一時停止の通知", || env.has_notice("control.paused")).await;
		outcomes.push(error_keys(&env));
	}
	assert_eq!(outcomes[0], outcomes[1], "panic と Unavailable で同じ通知");
}

/// 接続の処理が panic すると、接続の失敗と同じく `error.connect_failed` を知らせ、キューと再生状態を消して
/// 退出すること。アクターは止まらず、次の `?p` で接続し直して再生する。
#[tokio::test]
async fn connect_panic_reports_connect_failed() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.audio.panic_next_connect();

	env.play(PLAYLIST_URL);
	wait_until("接続の失敗の通知", || {
		env.has_notice("error.connect_failed")
	})
	.await;
	env.barrier().await;

	assert_eq!(env.count_notice("error.connect_failed"), 1);
	assert!(env.queue_ids().is_empty());
	assert!(env.playback().is_empty());
	assert!(plays(&env.audio).is_empty());
	assert_eq!(connects(&env.audio), 1);

	let c = vid('c');
	env.set_videos(&[&c]);
	env.play(&watch_url(&c));
	wait_until("次の ?p の再生", || started(&env.audio, &c)).await;
	assert_eq!(connects(&env.audio), 2);
}

/// `play` が時間切れ以外の理由で失敗すると、回復の再接続はせず、曲に固有でない飛ばしとして
/// `error.track_skipped` を知らせて次の曲を再生すること。
#[tokio::test]
async fn play_failure_other_than_timeout_skips() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.audio
		.fail_next(AudioOp::Play, AudioError::Failed("test".to_string()));

	env.play(PLAYLIST_URL);
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;

	assert_eq!(titles_of(&env, "error.track_skipped"), vec![title(&a)]);
	let played: Vec<TrackKey> = plays(&env.audio).into_iter().map(|r| r.key).collect();
	assert_eq!(played, vec![a, b.clone()]);
	assert_eq!(titles_of(&env, "play.now_playing"), vec![title(&b)]);
	// 時間切れと違い、セッションは壊れていないとみなす
	assert_eq!(connects(&env.audio), 1);
	assert!(!disconnected(&env.audio));
	assert!(!env.has_notice("error.fetch_stopped"));
	assert_eq!(env.playback()[0].item.key, b);
	assert!(env.queue_ids().is_empty());
}

/// `playback_state` の削除を失敗させる (今の曲をキューへ戻す書き込みの失敗の再現)。
/// - 書き込みは 1 回分の取り消しの単位で行うため、同じ書き込みのキューへ戻す変更も取り消される
async fn fail_playback_delete(env: &Env) {
	env.write(|c| {
		c.execute_batch(
			"CREATE TRIGGER fail_playback_delete BEFORE DELETE ON playback_state
			 BEGIN SELECT RAISE(ABORT, 'test'); END;",
		)?;
		Ok(())
	})
	.await;
}

/// `fail_playback_delete` で作った失敗を取り除く (DB が直った状態の再現)。
async fn allow_playback_delete(env: &Env) {
	env.write(|c| {
		c.execute_batch("DROP TRIGGER fail_playback_delete")?;
		Ok(())
	})
	.await;
}

/// キューへ戻す書き込みに失敗して止めた後の状態を確かめ、DB が直ってから `?p` で新しい曲を足すと、
/// `playback_state` に残っていた曲を最初に再生し、どの曲も失わないことを確かめる。
///
/// - 失敗の直後: 書き込みごと取り消されるため、止めた曲はキューへ戻らず `playback_state` に残る。
///   `error.save_failed` はセッションのテキストチャンネルへ送り、切断は済ませる
/// - 次のセッションの最初の取り出しが、残っていた曲をキューの先頭へ戻してから取り出す
///
/// # 引数
/// - `leftover`: 止めたときの今の曲
/// - `rest`: 止めたときのキューの残り (順に)
///
/// # 例
/// `assert_leftover_plays_first(&env, &a, &[b.clone()]).await;`
async fn assert_leftover_plays_first(env: &Env, leftover: &TrackKey, rest: &[TrackKey]) {
	let channel = env
		.notices()
		.into_iter()
		.find(|(_, n)| n.key == "error.save_failed")
		.map(|(channel, _)| channel);
	assert_eq!(channel, Some(text()));
	assert!(disconnected(&env.audio));
	assert_eq!(env.queue_ids(), rest.to_vec());
	let states = env.playback();
	assert_eq!(states.len(), 1);
	assert_eq!(states[0].item.key, *leftover);

	allow_playback_delete(env).await;
	let fresh = vid('n');
	env.set_videos(&[leftover, &fresh]);
	let plays_before = plays(&env.audio).len();
	// 解決が参加より先に終わる順にする (残っていた曲がまだ今の曲になっていない間に足す)
	env.audio.hold_connect();
	env.play(&watch_url(&fresh));
	wait_until("新しい曲の追加", || env.queue_ids().contains(&fresh)).await;
	env.audio.release_connect();
	wait_until("残っていた曲の再生", || {
		plays(&env.audio).len() > plays_before
	})
	.await;
	env.barrier().await;

	assert_eq!(plays(&env.audio)[plays_before].key, *leftover);
	// 残っていた曲が先に鳴るため、新しい曲はすぐ再生せず「追加しました」を出す。
	// 待機数は、残っていた曲が今の曲になった後のキューの曲数 (足した曲を含む)
	let waiting = env
		.notices()
		.into_iter()
		.filter(|(_, n)| n.key == "play.queued")
		.find_map(|(_, n)| match n.card {
			Some(Card::Queued(card)) if card.key == fresh => Some(card.waiting),
			_ => None,
		});
	assert_eq!(
		waiting,
		Some(rest.len() as u32 + 1),
		"新しい曲の追加の通知が無い"
	);
	let mut expected = rest.to_vec();
	expected.push(fresh);
	assert_eq!(env.queue_ids(), expected);
	assert_eq!(env.playback()[0].item.key, *leftover);
}

/// 取得の不調で再生を止めるとき、今の曲をキューへ戻す書き込みに失敗したら、`error.fetch_stopped` の
/// 代わりに `error.save_failed` を 1 回だけ知らせること (退出は済ませる)。
/// DB が直った後の次の `?p` では、戻せなかった曲を最初に再生し、曲を失わない。
///
/// - 1 回の取得の不調で止めるため、やり直しの回数を 0、連続の上限を 1 にする
#[tokio::test]
async fn save_failure_on_fetch_stop_reports_save_failed() {
	let env = Env::with_config(|c| {
		c.worker.max_retries = 0;
		c.playback.skip_streak_limit = 1;
	});
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.resolver.set_result(&a, Err(ResolveError::Unavailable));
	fail_playback_delete(&env).await;

	env.play(PLAYLIST_URL);
	wait_until("保存の失敗の通知", || {
		env.has_notice("error.save_failed")
	})
	.await;
	env.barrier().await;

	assert_eq!(error_keys(&env), vec!["error.save_failed"]);
	assert!(plays(&env.audio).is_empty());
	assert_eq!(env.resolver.resolve_count(&b), 0, "次の曲へ進まない");
	assert_leftover_plays_first(&env, &a, &[b]).await;
}

/// キューが空のまま戻せなかった曲が残ったときも、次の `?p` で足した曲に「追加しました」を出し、
/// 残っていた曲を先に再生すること。
#[tokio::test]
async fn leftover_with_empty_queue_still_reports_queued() {
	let env = Env::with_config(|c| {
		c.worker.max_retries = 0;
		c.playback.skip_streak_limit = 1;
	});
	let a = vid('a');
	env.set_playlist(&[&a]);
	env.resolver.set_result(&a, Err(ResolveError::Unavailable));
	fail_playback_delete(&env).await;

	env.play(PLAYLIST_URL);
	wait_until("保存の失敗の通知", || {
		env.has_notice("error.save_failed")
	})
	.await;
	env.barrier().await;

	assert_leftover_plays_first(&env, &a, &[]).await;
}

/// 回復の再接続に失敗したとき、今の曲をキューへ戻す書き込みに失敗したら、`error.rejoin_failed` の
/// 代わりに `error.save_failed` を知らせること。
/// DB が直った後の次の `?p` では、戻せなかった曲を最初に再生し、曲を失わない。
#[tokio::test]
async fn save_failure_on_rejoin_failure_reports_save_failed() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;
	fail_playback_delete(&env).await;

	env.audio
		.fail_next(AudioOp::Connect, AudioError::Failed("test".to_string()));
	lose_connection(&env).await;
	wait_until("保存の失敗の通知", || {
		env.has_notice("error.save_failed")
	})
	.await;
	env.barrier().await;

	assert_eq!(error_keys(&env), vec!["error.save_failed"]);
	assert_eq!(connects(&env.audio), 2);
	assert_leftover_plays_first(&env, &a, &[b]).await;
}
