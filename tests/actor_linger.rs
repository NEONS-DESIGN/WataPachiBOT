//! GuildActor の、キューを流し終えた後の待ち (`playback.linger_secs`) の試験。
//! - 環境と待ちの補助は `support/actor_env.rs` にある。環境の既定は待ち 0 なので、ここでは値を入れて作る
//! - 時間を止めた試験では、試験側は tokio のタイマーを待たず、`tokio::time::advance` だけで時間を進める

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
use fake_notifier::Logged;
use watapachi_bot::audio::backend::{AudioError, AudioEvent, DisconnectKind};
use watapachi_bot::domain::{ChannelId, TrackKey};
use watapachi_bot::guild::message::{ClearRange, GuildCommand};

/// 試験で使う待ちの秒数。
const LINGER_SECS: u64 = 30;
/// 時間を止めた試験で、待ちの終わりの直前を見るために引く時間。
const JUST_BEFORE: Duration = Duration::from_secs(1);
/// 別のボイスチャンネル。
const OTHER_VOICE: u64 = 21;

/// 待ちを入れた環境を作る。
fn linger_env() -> Env {
	Env::with_config(|config| config.playback.linger_secs = LINGER_SECS)
}

/// 接続の呼び出しの数。
fn connects(audio: &FakeAudio) -> usize {
	audio
		.calls()
		.iter()
		.filter(|call| matches!(call, AudioCall::Connect { .. }))
		.count()
}

/// 1 曲を再生し終え、待ちに入るまで進める。
async fn play_and_finish(env: &Env, id: &TrackKey) {
	env.set_videos(&[id]);
	env.play(&watch_url(id));
	wait_until("再生の開始", || started(&env.audio, id)).await;
	end_track(env, id).await;
	wait_until("再生の終了の通知", || {
		env.has_notice("play.completed")
	})
	.await;
	env.barrier().await;
}

/// 流し終えた後は接続したまま待ち、時間を過ぎたら知らせずに退出すること。
#[tokio::test(start_paused = true)]
async fn linger_keeps_connection_then_leaves_silently() {
	let env = linger_env();
	let a = vid('a');
	play_and_finish(&env, &a).await;
	assert!(!disconnected(&env.audio));

	tokio::time::advance(Duration::from_secs(LINGER_SECS) - JUST_BEFORE).await;
	settle().await;
	env.barrier().await;
	assert!(!disconnected(&env.audio));

	tokio::time::advance(JUST_BEFORE).await;
	wait_until("退出", || disconnected(&env.audio)).await;
	env.barrier().await;
	assert_eq!(env.count_notice("play.completed"), 1);
	assert!(!env.has_notice("control.auto_left"));
	assert!(env.playback().is_empty());
}

/// 待ちの間の `?p` は接続し直さずに再生し、準備中を知らせること。
#[tokio::test]
async fn play_during_linger_reuses_connection() {
	let env = linger_env();
	let (a, b) = (vid('a'), vid('b'));
	play_and_finish(&env, &a).await;
	let preparing = env.count_notice("play.preparing");

	env.set_videos(&[&a, &b]);
	env.play(&watch_url(&b));
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;

	assert_eq!(connects(&env.audio), 1);
	assert!(!disconnected(&env.audio));
	assert_eq!(env.count_notice("play.preparing"), preparing + 1);
	assert_eq!(env.count_notice("play.now_playing"), 2);
	assert_eq!(env.playback()[0].item.key, b);
}

/// 待ちの間に別のボイスチャンネルから `?p` されたら、退出してそのチャンネルへ入り直すこと。
#[tokio::test]
async fn play_from_other_voice_during_linger_rejoins_there() {
	let env = linger_env();
	let (a, b) = (vid('a'), vid('b'));
	play_and_finish(&env, &a).await;

	env.set_videos(&[&a, &b]);
	let other = ChannelId::new(OTHER_VOICE);
	env.handle()
		.try_send(play_message(&watch_url(&b), Some(other)))
		.unwrap();
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;

	let calls = env.audio.calls();
	let left = calls.iter().position(|call| *call == AudioCall::Disconnect);
	let joined = calls.iter().position(|call| {
		*call
			== AudioCall::Connect {
				guild: guild(),
				channel: other,
			}
	});
	assert!(
		matches!((left, joined), (Some(l), Some(j)) if l < j),
		"{calls:?}"
	);
	assert!(!env.has_notice("error.not_same_channel"));
}

/// 待ちの間に聞き手が居なくなったら、待たずに知らせずに退出すること。
#[tokio::test]
async fn no_listeners_during_linger_leaves_at_once() {
	let env = linger_env();
	let a = vid('a');
	play_and_finish(&env, &a).await;

	env.listeners(0);
	wait_until("退出", || disconnected(&env.audio)).await;
	env.barrier().await;
	assert!(!env.has_notice("control.auto_left"));
}

/// 待ちの間に接続が切れたら、入り直さずに退出すること。
#[tokio::test]
async fn lost_connection_during_linger_leaves_without_rejoin() {
	let env = linger_env();
	let a = vid('a');
	play_and_finish(&env, &a).await;

	env.audio
		.emit(AudioEvent::Disconnected {
			reason: DisconnectKind::Lost,
		})
		.await;
	wait_until("退出", || disconnected(&env.audio)).await;
	env.barrier().await;
	assert_eq!(connects(&env.audio), 1);
}

/// 待ちの後の `?p` が失敗しても、再生の終了を重ねて知らせず、また待つこと。
#[tokio::test]
async fn failed_play_after_linger_does_not_repeat_completed() {
	let env = linger_env();
	let (a, missing) = (vid('a'), vid('m'));
	play_and_finish(&env, &a).await;

	// 結果を指定していない動画は NotFound で失敗する
	env.play(&watch_url(&missing));
	wait_until("失敗の通知", || {
		env.has_notice("error.lookup_not_found")
	})
	.await;
	env.barrier().await;

	assert_eq!(env.count_notice("play.completed"), 1);
	assert!(!disconnected(&env.audio));
}

/// 待ちの間の `?rejoin` は、退出の知らせ (聞き手 0 人) が途中で届いても入り直し、待ちを続けること。
#[tokio::test]
async fn rejoin_during_linger_reconnects_and_keeps_waiting() {
	let env = linger_env();
	let (a, b) = (vid('a'), vid('b'));
	play_and_finish(&env, &a).await;

	env.audio.hold_connect();
	env.send(GuildCommand::Rejoin);
	env.barrier().await;
	env.listeners(0);
	env.barrier().await;
	env.audio.release_connect();
	wait_until("再接続の通知", || env.has_notice("control.rejoined")).await;
	env.listeners(1);
	env.barrier().await;
	assert_eq!(connects(&env.audio), 2);
	assert_eq!(disconnects(&env.audio), 1, "入り直した後に退出した");
	assert_eq!(env.count_notice("play.completed"), 1);
	assert!(!env.has_notice("error.queue_empty"));

	env.set_videos(&[&a, &b]);
	env.play(&watch_url(&b));
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	assert_eq!(connects(&env.audio), 2);
}

/// 待ちの間に音声の呼び出しが時間切れになったら、入り直さずに退出すること。
#[tokio::test]
async fn call_timeout_during_linger_leaves_without_rejoin() {
	let env = linger_env();
	let a = vid('a');
	play_and_finish(&env, &a).await;

	env.audio.fail_next(AudioOp::SetVolume, AudioError::Timeout);
	env.send(GuildCommand::SetVolume { percent: 50 });
	wait_until("退出", || disconnected(&env.audio)).await;
	env.barrier().await;
	assert_eq!(connects(&env.audio), 1);
}

/// 待ちの間に別のボイスチャンネルから `?p` されたら、前の接続の切断を待たずに準備中の通知と解決を始めること。
#[tokio::test]
async fn play_from_other_voice_does_not_wait_for_disconnect() {
	let env = linger_env();
	let (a, b) = (vid('a'), vid('b'));
	play_and_finish(&env, &a).await;
	let preparing = env.count_notice("play.preparing");

	env.set_videos(&[&a, &b]);
	env.audio.hold_disconnect();
	env.handle()
		.try_send(play_message(
			&watch_url(&b),
			Some(ChannelId::new(OTHER_VOICE)),
		))
		.unwrap();
	wait_until("切断の前の通知と解決", || {
		env.count_notice("play.preparing") == preparing + 1 && env.resolver.resolve_count(&b) == 1
	})
	.await;
	assert_eq!(connects(&env.audio), 1, "切断の前に入り直さない");

	env.audio.release_disconnect();
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
}

/// 接続を待つ間にキューを消したら、準備中のメッセージをキューが空の知らせに置き換えること。
///
/// - 待ちの有無によらない
#[tokio::test]
async fn clearing_queue_while_connecting_replaces_preparing() {
	for linger_secs in [0, LINGER_SECS] {
		let env = Env::with_config(|config| config.playback.linger_secs = linger_secs);
		let a = vid('a');
		env.set_videos(&[&a]);
		env.audio.hold_connect();
		env.play(&watch_url(&a));
		wait_until("キューへの追加", || env.queue_ids().len() == 1).await;
		env.send(GuildCommand::Clear {
			range: ClearRange::All,
		});
		env.barrier().await;
		env.audio.release_connect();
		wait_until("キューが空の通知", || {
			env.has_notice("error.queue_empty")
		})
		.await;
		assert!(env.notifier.log().contains(&Logged::Edited {
			target: 1,
			key: "error.queue_empty"
		}));
		assert!(!env.has_notice("play.completed"));
	}
}

/// 切断の呼び出しの数。
fn disconnects(audio: &FakeAudio) -> usize {
	audio
		.calls()
		.iter()
		.filter(|call| **call == AudioCall::Disconnect)
		.count()
}
