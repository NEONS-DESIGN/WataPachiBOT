//! 管理画面からの操作と、状態の読み取りの試験。
//! - 環境と待ちの補助は `support/actor_env.rs` にある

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
use fake_audio::{AudioCall, AudioOp};
use tokio::sync::oneshot;
use watapachi_bot::audio::access::{AccessVerdict, Denial};
use watapachi_bot::audio::backend::AudioError;
use watapachi_bot::db::playback::{self, PlaybackState};
use watapachi_bot::db::queue::{self, NewQueueItem};
use watapachi_bot::domain::{ChannelId, TrackKey, UserId};
use watapachi_bot::guild::message::{
	GuildCommand, GuildMessage, GuildSnapshot, OpOutcome, OpResult, Operation, RestoreRequest,
};
use watapachi_bot::guild::state::PlayerState;

/// 別のボイスチャンネル。
const OTHER_VOICE: u64 = 21;

/// 操作を送り、結果を待つ。
async fn operate(env: &Env, operation: Operation) -> OpResult {
	let (reply, mut result) = oneshot::channel();
	env.handle()
		.try_send(GuildMessage::Operate { operation, reply })
		.unwrap();
	let mut found = None;
	wait_until("操作の結果", || {
		found = result.try_recv().ok();
		found.is_some()
	})
	.await;
	found.unwrap()
}

/// 状態を読む。
async fn snapshot(env: &Env) -> GuildSnapshot {
	let (reply, mut result) = oneshot::channel();
	env.handle()
		.try_send(GuildMessage::Snapshot { reply })
		.unwrap();
	let mut found = None;
	wait_until("状態の写し", || {
		found = result.try_recv().ok();
		found.is_some()
	})
	.await;
	found.unwrap()
}

/// 状態が条件を満たすまで読み続ける。
async fn wait_snapshot(
	env: &Env,
	what: &str,
	cond: impl Fn(&GuildSnapshot) -> bool,
) -> GuildSnapshot {
	for _ in 0..1000 {
		let found = snapshot(env).await;
		if cond(&found) {
			return found;
		}
		std::thread::sleep(POLL);
	}
	panic!("待ち切れません: {what}");
}

/// `ids` のプレイリストの再生を始める。
async fn start(env: &Env, ids: &[&TrackKey]) {
	env.set_playlist(ids);
	env.play(PLAYLIST_URL);
	wait_until("再生の開始", || started(&env.audio, ids[0])).await;
	env.barrier().await;
}

/// 再生のセッションなしで、キューにだけ曲を入れる。
async fn fill_queue(env: &Env, ids: &[&TrackKey]) {
	env.set_videos(ids);
	let items: Vec<NewQueueItem> = ids
		.iter()
		.map(|id| NewQueueItem {
			key: (*id).clone(),
			title: title(id),
			duration_s: Some(10),
			requester_id: UserId::new(USER),
		})
		.collect();
	env.write(move |c| queue::append(c, guild(), &items, 100).map(drop))
		.await;
}

fn join() -> Operation {
	Operation::Join {
		voice: voice(),
		text: text(),
	}
}

#[tokio::test]
async fn snapshot_reports_track_and_state() {
	let env = Env::new();
	assert_eq!(snapshot(&env).await.state, PlayerState::Idle);
	let (a, b) = (vid('a'), vid('b'));
	start(&env, &[&a, &b]).await;
	let shot = snapshot(&env).await;
	assert_eq!(shot.state, PlayerState::Playing);
	assert_eq!(shot.voice, Some(voice()));
	let track = shot.track.expect("今の曲");
	assert_eq!(
		(track.title, track.duration_s, track.started),
		(title(&a), Some(10), true)
	);
	// 位置を音声に問い合わせない
	assert!(!env.audio.calls().contains(&AudioCall::Position));
}

#[tokio::test(start_paused = true)]
async fn snapshot_does_not_extend_idle() {
	let env = Env::with_config(|config| config.limits.actor_idle_timeout_secs = 100);
	assert_eq!(snapshot(&env).await.state, PlayerState::Idle);
	for _ in 0..101 {
		let (reply, _result) = oneshot::channel();
		let _ = env
			.registry
			.send_existing(guild(), GuildMessage::Snapshot { reply });
		settle().await;
		tokio::time::advance(Duration::from_secs(1)).await;
	}
	wait_until("アクターの終了", || !env.registry.contains(guild())).await;
}

#[tokio::test]
async fn pause_and_resume_work_without_a_voice_channel() {
	let env = Env::new();
	let a = vid('a');
	start(&env, &[&a]).await;
	assert_eq!(
		operate(&env, Operation::Pause).await.outcome,
		OpOutcome::Done
	);
	assert_eq!(snapshot(&env).await.state, PlayerState::Paused);
	// 成功は Discord にも知らせる
	wait_until("一時停止の通知", || env.has_notice("control.paused")).await;
	let again = operate(&env, Operation::Pause).await;
	assert_eq!(again.outcome, OpOutcome::Rejected);
	assert_eq!(again.notice.key, "error.already_paused");
	assert_eq!(
		operate(&env, Operation::Resume).await.outcome,
		OpOutcome::Done
	);
	env.barrier().await;
	// 断った操作は Discord に知らせない
	assert!(!env.has_notice("error.already_paused"));
}

#[tokio::test]
async fn volume_and_loop_work_while_disconnected() {
	let env = Env::new();
	let done = operate(&env, Operation::SetVolume { percent: 50 }).await;
	assert_eq!(done.outcome, OpOutcome::Done);
	let bad = operate(&env, Operation::SetVolume { percent: 201 }).await;
	assert_eq!(bad.outcome, OpOutcome::Rejected);
	assert_eq!(bad.notice.key, "error.volume_out_of_range");
	assert_eq!(
		operate(&env, Operation::ToggleLoop).await.notice.key,
		"control.loop_on"
	);
	// 通知先が無いので Discord には何も送らない
	assert!(env.notices().is_empty());
}

#[tokio::test]
async fn leave_keeping_queue_puts_current_first() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	start(&env, &[&a, &b]).await;
	let left = operate(&env, Operation::Leave { keep_queue: true }).await;
	assert_eq!(left.outcome, OpOutcome::Done);
	assert!(disconnected(&env.audio));
	assert_eq!(env.queue_ids(), vec![a, b]);
	assert!(env.playback().is_empty());
	let again = operate(&env, Operation::Leave { keep_queue: true }).await;
	assert_eq!(again.notice.key, "error.not_connected");
}

#[tokio::test]
async fn leave_without_keeping_clears_queue() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	start(&env, &[&a, &b]).await;
	let left = operate(&env, Operation::Leave { keep_queue: false }).await;
	assert_eq!(left.outcome, OpOutcome::Done);
	assert!(env.queue_ids().is_empty());
}

#[tokio::test]
async fn join_plays_the_queue_head() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	fill_queue(&env, &[&a, &b]).await;
	assert_eq!(operate(&env, join()).await.outcome, OpOutcome::Accepted);
	wait_until("再生の開始", || started(&env.audio, &a)).await;
	let shot = wait_snapshot(&env, "参加の結果", |shot| shot.last_result.is_some()).await;
	let late = shot.last_result.unwrap();
	assert!(late.ok);
	assert_eq!(late.notice.key, "web.joined");
	assert_eq!(env.queue_ids(), vec![b]);
	let again = operate(&env, join()).await;
	assert_eq!(again.notice.key, "web.already_connected");
}

#[tokio::test]
async fn join_with_an_empty_queue_is_rejected() {
	let env = Env::new();
	let result = operate(&env, join()).await;
	assert_eq!(result.outcome, OpOutcome::Rejected);
	assert_eq!(result.notice.key, "error.queue_empty");
	assert!(env.audio.calls().is_empty());
}

#[tokio::test]
async fn denied_join_keeps_the_queue() {
	let env = Env::new();
	let a = vid('a');
	fill_queue(&env, &[&a]).await;
	env.access.set(AccessVerdict::Denied(Denial::Full));
	let result = operate(&env, join()).await;
	assert_eq!(result.outcome, OpOutcome::Rejected);
	assert_eq!(result.notice.key, "error.voice_full");
	assert_eq!(env.queue_ids(), vec![a]);
	assert!(env.notices().is_empty());
}

#[tokio::test]
async fn failed_join_keeps_the_queue_and_reports_late() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	fill_queue(&env, &[&a, &b]).await;
	env.audio.fail_next(AudioOp::Connect, AudioError::Timeout);
	assert_eq!(operate(&env, join()).await.outcome, OpOutcome::Accepted);
	let shot = wait_snapshot(&env, "参加の失敗", |shot| shot.last_result.is_some()).await;
	let late = shot.last_result.unwrap();
	assert!(!late.ok);
	assert_eq!(late.notice.key, "error.connect_failed");
	assert_eq!(shot.state, PlayerState::Idle);
	assert_eq!(env.queue_ids(), vec![a.clone(), b]);
	// 準備中の知らせが残らないよう、受け付けた後の失敗は Discord にも出す
	wait_until("失敗の通知", || env.has_notice("error.connect_failed")).await;
	// もう一度参加できる
	assert_eq!(operate(&env, join()).await.outcome, OpOutcome::Accepted);
	wait_until("再生の開始", || started(&env.audio, &a)).await;
}

#[tokio::test]
async fn failed_play_still_clears_the_queue() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	fill_queue(&env, &[&a]).await;
	env.set_videos(&[&b]);
	env.audio.fail_next(AudioOp::Connect, AudioError::Timeout);
	env.play(&watch_url(&b));
	wait_until("失敗の通知", || env.has_notice("error.connect_failed")).await;
	wait_until("キューの削除", || env.queue_ids().is_empty()).await;
}

#[tokio::test]
async fn remove_track_uses_the_row_id() {
	let env = Env::new();
	let (a, b, c) = (vid('a'), vid('b'), vid('c'));
	start(&env, &[&a, &b, &c]).await;
	let id = queue::list(&env.conn(), guild(), 1, 1).unwrap()[0].id;
	// 表示の後に曲が進んで、番号がずれる
	end_track(&env, &a).await;
	wait_until("次の曲の開始", || started(&env.audio, &b)).await;
	env.barrier().await;
	assert_eq!(
		operate(&env, Operation::RemoveTrack { id }).await.outcome,
		OpOutcome::Done
	);
	assert!(env.queue_ids().is_empty());
	let gone = operate(&env, Operation::RemoveTrack { id }).await;
	assert_eq!(gone.notice.key, "web.track_gone");
}

#[tokio::test]
async fn rejoin_and_move_report_late_results() {
	let env = Env::new();
	let a = vid('a');
	start(&env, &[&a]).await;
	assert_eq!(
		operate(&env, Operation::Rejoin).await.outcome,
		OpOutcome::Accepted
	);
	let shot = wait_snapshot(&env, "再参加の結果", |shot| {
		shot.last_result.is_some()
	})
	.await;
	assert_eq!(shot.last_result.unwrap().notice.key, "control.rejoined");
	wait_until("再参加の後の再生", || plays(&env.audio).len() == 2).await;
	env.barrier().await;

	let other = ChannelId::new(OTHER_VOICE);
	let moved = operate(&env, Operation::Move { voice: other }).await;
	assert_eq!(moved.outcome, OpOutcome::Accepted);
	let shot = wait_snapshot(&env, "移動の結果", |shot| {
		shot.last_result
			.as_ref()
			.is_some_and(|late| late.notice.key == "control.moved")
	})
	.await;
	assert_eq!(shot.voice, Some(other));
}

#[tokio::test]
async fn failed_rejoin_is_reported() {
	let env = Env::new();
	let a = vid('a');
	start(&env, &[&a]).await;
	env.audio.fail_next(AudioOp::Connect, AudioError::Timeout);
	assert_eq!(
		operate(&env, Operation::Rejoin).await.outcome,
		OpOutcome::Accepted
	);
	let shot = wait_snapshot(&env, "再参加の失敗", |shot| {
		shot.last_result.is_some()
	})
	.await;
	assert!(!shot.last_result.unwrap().ok);
	assert_eq!(env.queue_ids(), vec![a]);
}

#[tokio::test]
async fn operations_are_blocked_while_recovering() {
	let env = Env::new();
	let a = vid('a');
	start(&env, &[&a]).await;
	env.audio.hold_connect();
	assert_eq!(
		operate(&env, Operation::Rejoin).await.outcome,
		OpOutcome::Accepted
	);
	for operation in [Operation::Skip, Operation::Rejoin, join()] {
		let result = operate(&env, operation).await;
		assert_eq!(result.notice.key, "error.recovering", "{operation:?}");
	}
	let left = operate(&env, Operation::Leave { keep_queue: true }).await;
	assert_eq!(left.outcome, OpOutcome::Done);
	env.audio.release_connect();
	env.barrier().await;
	assert_eq!(env.queue_ids(), vec![a]);
}

/// 起動時の復元で、接続の途中に「キューを残して退出」しても、復元する曲を失わないこと。
#[tokio::test]
async fn leaving_during_restore_keeps_the_saved_track() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	start(&env, &[&a, &b]).await;
	env.shutdown_all().await;
	let env = env.reopen().await;
	let saved = env.playback().remove(0);
	assert_eq!(saved.item.key, a);
	env.audio.hold_connect();
	env.handle()
		.try_send(GuildMessage::Restore(RestoreRequest {
			state: saved,
			listeners: 1,
		}))
		.unwrap();
	wait_snapshot(&env, "復元の接続", |shot| {
		shot.state == PlayerState::Connecting
	})
	.await;
	let left = operate(&env, Operation::Leave { keep_queue: true }).await;
	assert_eq!(left.outcome, OpOutcome::Done);
	env.audio.release_connect();
	env.barrier().await;
	assert_eq!(env.queue_ids(), vec![a, b]);
	assert!(env.playback().is_empty());
}

/// 流し終えた後の待ちの間に再参加しても、入り直して結果を残すこと。
#[tokio::test]
async fn rejoin_during_linger_reports_late_result() {
	let env = Env::with_config(|config| config.playback.linger_secs = 30);
	let a = vid('a');
	start(&env, &[&a]).await;
	end_track(&env, &a).await;
	wait_snapshot(&env, "待ち", |shot| shot.lingering).await;

	env.audio.hold_connect();
	assert_eq!(
		operate(&env, Operation::Rejoin).await.outcome,
		OpOutcome::Accepted
	);
	env.listeners(0);
	env.barrier().await;
	env.audio.release_connect();
	let shot = wait_snapshot(&env, "再参加の結果", |shot| {
		shot.last_result.is_some()
	})
	.await;
	assert_eq!(shot.last_result.unwrap().notice.key, "control.rejoined");
	assert_eq!(shot.state, PlayerState::Preparing);
}

/// 残ったキューから参加するとき、接続を待つ間に先頭の曲の解決を始めること。
#[tokio::test]
async fn join_resolves_the_queue_head_while_connecting() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	fill_queue(&env, &[&a, &b]).await;
	env.audio.hold_connect();
	assert_eq!(operate(&env, join()).await.outcome, OpOutcome::Accepted);
	wait_until("接続を待つ間の解決", || {
		env.resolver.resolve_count(&a) == 1
	})
	.await;
	assert!(plays(&env.audio).is_empty());
	env.audio.release_connect();
	wait_until("再生の開始", || started(&env.audio, &a)).await;
	assert_eq!(env.resolver.resolve_count(&a), 1, "解決を重ねない");
}

/// 残ったキューがあるときの `?p` は、接続を待つ間に、足した曲でなく先頭の曲の解決を始めること。
#[tokio::test]
async fn play_with_leftover_queue_resolves_the_head_while_connecting() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	fill_queue(&env, &[&a]).await;
	env.set_videos(&[&b]);
	env.audio.hold_connect();
	env.play(&watch_url(&b));
	wait_until("接続を待つ間の先頭の解決", || {
		env.resolver.resolve_count(&a) == 1
	})
	.await;
	env.audio.release_connect();
	wait_until("先頭の曲の再生", || started(&env.audio, &a)).await;
	assert_eq!(env.resolver.resolve_count(&a), 1, "解決を重ねない");
}

/// キューへ戻せず再生状態にだけ残った曲があれば、キューの先頭でなくその曲の解決を始めること。
#[tokio::test]
async fn join_resolves_the_leftover_track_first() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	fill_queue(&env, &[&a, &b]).await;
	// a を再生状態へ移す (キューへ戻す書き込みに失敗した後の形)
	env.write(|c| {
		let head = queue::pop_front(c, guild())?.expect("先頭の曲");
		playback::upsert(
			c,
			&PlaybackState {
				guild_id: guild(),
				voice_channel_id: voice(),
				text_channel_id: text(),
				item: head.item,
				position_ms: 0,
				paused: false,
			},
		)
	})
	.await;
	env.audio.hold_connect();
	assert_eq!(operate(&env, join()).await.outcome, OpOutcome::Accepted);
	wait_until("接続を待つ間の解決", || {
		env.resolver.resolve_count(&a) == 1
	})
	.await;
	assert_eq!(env.resolver.resolve_count(&b), 0);
	env.audio.release_connect();
	wait_until("再生の開始", || started(&env.audio, &a)).await;
}

/// 消えた行の番号が次の曲に付いて、古い表示からの削除で別の曲を消さないこと。
#[tokio::test]
async fn remove_track_does_not_hit_a_later_track() {
	let env = Env::new();
	let (a, b, c) = (vid('a'), vid('b'), vid('c'));
	start(&env, &[&a, &b, &c]).await;
	let shown = queue::list(&env.conn(), guild(), 1, 1).unwrap()[0].id;
	// 最後に足した c を今の曲にし、a が先頭へ戻る
	env.send(GuildCommand::PlayNow { index: 2 });
	wait_until("曲の入れ替え", || {
		env.queue_ids() == vec![a.clone(), b.clone()]
	})
	.await;
	let gone = operate(&env, Operation::RemoveTrack { id: shown }).await;
	assert_eq!(gone.notice.key, "web.track_gone");
	assert_eq!(env.queue_ids(), vec![a, b]);
}
