//! GuildActor の再生の流れの試験。音声、解決、通知は偽実装を使い、DB は一時ディレクトリの実 DB を使う。
//! - 環境と待ちの補助は `support/actor_env.rs` にある
//! - `#[tokio::test]` は現在のスレッドで動くランタイム。試験側が譲るまでアクターは進まない
//! - 時間を止めた試験では、試験側は tokio のタイマーを待たない (仮想時間を勝手に進めないため)

#[path = "support/actor_env.rs"]
mod actor_env;
#[path = "support/fake_audio.rs"]
mod fake_audio;
#[path = "support/fake_notifier.rs"]
mod fake_notifier;
#[path = "support/fake_resolver.rs"]
mod fake_resolver;
#[path = "support/hls_server.rs"]
mod hls_server;

use std::sync::Arc;
use std::time::{Duration, Instant};

use actor_env::*;
use fake_audio::{AudioCall, AudioOp, FakeAudio};
use fake_notifier::Logged::{Edited, Sent};
use hls_server::{HlsServer, TEST_HOST};
use watapachi_bot::audio::backend::{AudioError, AudioEvent, DisconnectKind, PlayRequest, TrackId};
use watapachi_bot::audio::hls::{build_index, HlsIndex};
use watapachi_bot::config::{HlsSourceConfig, SoundCloudConfig};
use watapachi_bot::db::queue::NewQueueItem;
use watapachi_bot::db::settings;
use watapachi_bot::domain::{
	ChannelId, GuildId, PlaylistMeta, Priority, ResolveError, ResolveErrorCode, ResolvedStream,
	TrackKey, TrackKind, TrackMeta, UserId,
};
use watapachi_bot::guild::message::{
	GuildCommand, GuildMessage, LookupKind, QueryResult, TickKind,
};
use watapachi_bot::guild::notifier::{Card, Notice, TrackCard};
use watapachi_bot::guild::query::Query;
use watapachi_bot::guild::registry::GuildBusy;

#[tokio::test]
async fn play_url_connects_and_starts() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);

	env.play(&watch_url(&a));
	wait_until("再生の開始の通知", || {
		env.has_notice("play.now_playing")
	})
	.await;

	assert_eq!(
		env.audio.calls()[0],
		AudioCall::Connect {
			guild: guild(),
			channel: voice()
		}
	);
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &a)]);
	// 動画 URL の解決結果をそのまま再生に使い、解決し直さない
	assert_eq!(
		env.resolver.resolve_calls(),
		vec![(a.clone(), Priority::Interactive)]
	);
	assert_eq!(
		env.notice_keys(),
		vec!["play.preparing", "play.now_playing"]
	);
	assert_eq!(
		env.notice_args("play.now_playing"),
		Some(vec![("title", title(&a))])
	);
	assert!(env.notices().iter().all(|(channel, _)| *channel == text()));

	let states = env.playback();
	assert_eq!(states.len(), 1);
	assert_eq!(states[0].item.key, a);
	assert_eq!(states[0].item.requester_id, UserId::new(USER));
	assert_eq!(
		(states[0].voice_channel_id, states[0].text_channel_id),
		(voice(), text())
	);
	assert_eq!((states[0].position_ms, states[0].paused), (0, false));
	assert!(env.queue_ids().is_empty());
}

#[tokio::test]
async fn play_without_voice_channel_notifies_error() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);

	env.handle()
		.try_send(play_message(&watch_url(&a), None))
		.unwrap();
	wait_until("エラーの通知", || {
		env.has_notice("error.not_in_voice")
	})
	.await;
	settle().await;

	assert_eq!(
		env.notices(),
		vec![(
			text(),
			Notice {
				key: "error.not_in_voice",
				args: vec![],
				card: None,
				lists: vec![],
			}
		)]
	);
	assert!(env.audio.calls().is_empty());
	assert!(env.resolver.resolve_calls().is_empty());
	assert!(env.playback().is_empty());
}

#[tokio::test]
async fn play_while_playing_queues_and_notifies() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_videos(&[&a, &b]);
	env.resolver.set_search("next song", Ok(meta(&b)));

	env.play(&watch_url(&a));
	wait_until("1 曲目の再生", || env.has_notice("play.now_playing")).await;
	env.play("next song");
	wait_until("追加の通知", || env.has_notice("play.queued")).await;

	assert_eq!(
		env.notice_args("play.queued"),
		Some(vec![("title", title(&b))])
	);
	assert_eq!(env.queue_ids(), vec![b.clone()]);
	// 追加のカードは曲と、追加した後のキューの曲数を持つ
	let card = env
		.notices()
		.into_iter()
		.find(|(_, n)| n.key == "play.queued")
		.and_then(|(_, n)| n.card);
	let Some(Card::Queued(card)) = card else {
		panic!("追加のカードが無い: {card:?}");
	};
	assert_eq!(card.key, b);
	assert_eq!(card.waiting, 1);
	assert_eq!(card.requester, UserId::new(USER));
	assert_eq!(card.guild, GuildId::new(GUILD));
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &a)]);
	assert_eq!(env.playback()[0].item.key, a);
}

#[tokio::test]
async fn playlist_starts_first_and_queues_rest() {
	let env = Env::new();
	let (a, b, c) = (vid('a'), vid('b'), vid('c'));
	env.set_playlist(&[&a, &b, &c]);

	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || env.has_notice("play.now_playing")).await;
	wait_until("追加の通知", || env.has_notice("play.playlist_queued")).await;

	assert_eq!(plays(&env.audio), vec![expected_request(&env, &a)]);
	assert_eq!(env.queue_ids(), vec![b, c]);
	assert_eq!(
		env.notice_args("play.playlist_queued"),
		Some(vec![
			("added", "3".to_string()),
			("rejected", "0".to_string())
		])
	);
	assert_eq!(
		env.resolver.playlist_calls(),
		vec![(PLAYLIST_URL.to_string(), env.config.defaults.playlist_limit)]
	);
	assert_eq!(env.playback()[0].item.key, a);
}

/// 一覧の要素に長さが無い曲 (Bandcamp のアルバムの曲など) は、解決で分かった長さを
/// 再生中のカードと履歴に当てる。解決済みのストリームで始める曲と、準備済み (`preload`) の曲の両方で当てる。
#[tokio::test]
async fn playlist_entry_without_duration_takes_resolved_duration() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_videos(&[&a, &b]);
	env.resolver.set_playlist(
		PLAYLIST_URL,
		Ok(PlaylistMeta {
			title: Some("list".to_string()),
			entries: [&a, &b]
				.iter()
				.map(|id| TrackMeta {
					duration_s: None,
					..meta(id)
				})
				.collect(),
			truncated: false,
		}),
	);
	let resolved = stream(&a).duration_s;
	assert!(resolved.is_some(), "試験の前提: 解決の結果は長さを持つ");

	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || env.has_notice("play.now_playing")).await;
	wait_until("2 曲目の準備", || !preloads(&env.audio).is_empty()).await;
	end_track(&env, &a).await;
	wait_until("2 曲目の再生", || {
		env.count_notice("play.now_playing") == 2
	})
	.await;
	wait_until("1 曲目の履歴", || !env.history().is_empty()).await;

	let cards: Vec<(TrackKey, Option<u32>)> = env
		.notices()
		.into_iter()
		.filter(|(_, n)| n.key == "play.now_playing")
		.filter_map(|(_, n)| match n.card {
			Some(Card::NowPlaying(card)) => Some((card.key, card.duration_s)),
			_ => None,
		})
		.collect();
	assert_eq!(cards, vec![(a.clone(), resolved), (b.clone(), resolved)]);
	let history = env.history();
	assert_eq!(history[0].item.key, a);
	assert_eq!(history[0].item.duration_s, resolved);
}

#[tokio::test]
async fn playlist_over_limit_reports_rejected_count() {
	let env = Env::new();
	env.write(|c| settings::set_queue_limit(c, guild(), 3))
		.await;
	let ids: Vec<TrackKey> = "abcde".chars().map(vid).collect();
	let refs: Vec<&TrackKey> = ids.iter().collect();
	env.set_playlist(&refs);

	env.play(PLAYLIST_URL);
	wait_until("追加の通知", || {
		env.has_notice("play.playlist_truncated")
	})
	.await;
	wait_until("1 曲目の再生", || env.has_notice("play.now_playing")).await;

	assert_eq!(
		env.notice_args("play.playlist_truncated"),
		Some(vec![
			("added", "3".to_string()),
			("rejected", "2".to_string())
		])
	);
	assert!(!env.has_notice("play.playlist_queued"));
	assert_eq!(env.queue_ids(), vec![ids[1].clone(), ids[2].clone()]);
	assert_eq!(env.playback()[0].item.key, ids[0]);
	let card = env
		.notices()
		.into_iter()
		.find(|(_, n)| n.key == "play.playlist_truncated")
		.and_then(|(_, n)| n.card);
	let Some(Card::Playlist(card)) = card else {
		panic!("プレイリストのカードが無い: {card:?}");
	};
	assert_eq!((card.added, card.rejected), (3, 2));
	assert_eq!(card.partial, None);
	assert_eq!(card.url, PLAYLIST_URL);
	assert_eq!(card.first_key, Some(ids[0].clone()));
	assert_eq!(card.requester, UserId::new(USER));
}

/// ワーカーが途中までにした一覧は、読めた曲数をプレイリストのカードで知らせる。
#[tokio::test]
async fn truncated_playlist_reports_partial_count() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_videos(&[&a, &b]);
	env.resolver.set_playlist(
		PLAYLIST_URL,
		Ok(PlaylistMeta {
			title: Some("list".to_string()),
			entries: vec![meta(&a), meta(&b)],
			truncated: true,
		}),
	);

	env.play(PLAYLIST_URL);
	wait_until("追加の通知", || env.has_notice("play.playlist_queued")).await;

	let card = env
		.notices()
		.into_iter()
		.find(|(_, n)| n.key == "play.playlist_queued")
		.and_then(|(_, n)| n.card);
	let Some(Card::Playlist(card)) = card else {
		panic!("プレイリストのカードが無い: {card:?}");
	};
	assert_eq!((card.added, card.rejected), (2, 0));
	assert_eq!(card.partial, Some(2));
}

#[tokio::test]
async fn playlist_with_full_queue_reports_queue_full() {
	let env = Env::new();
	env.write(|c| settings::set_queue_limit(c, guild(), 1))
		.await;
	let (a, b, c, d) = (vid('a'), vid('b'), vid('c'), vid('d'));
	env.set_videos(&[&a, &b]);
	env.resolver.set_search("next song", Ok(meta(&b)));
	env.set_playlist(&[&c, &d]);

	// 1 曲目を再生し、2 曲目でキューの上限 (1 曲) を埋めてからプレイリストを足す
	env.play(&watch_url(&a));
	wait_until("1 曲目の再生", || env.has_notice("play.now_playing")).await;
	env.play("next song");
	wait_until("2 曲目の追加", || env.has_notice("play.queued")).await;
	env.play(PLAYLIST_URL);
	wait_until("上限の通知", || env.has_notice("play.queue_full")).await;

	assert_eq!(
		env.notice_args("play.queue_full"),
		Some(vec![("limit", "1".to_string())])
	);
	assert!(!env.has_notice("play.playlist_truncated"));
}

#[tokio::test]
async fn track_end_starts_next_from_queue() {
	let env = Env::new();
	let (a, b, c) = (vid('a'), vid('b'), vid('c'));
	env.set_playlist(&[&a, &b, &c]);

	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	end_track(&env, &a).await;
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	wait_until("2 曲目の通知", || {
		env.count_notice("play.now_playing") == 2
	})
	.await;

	assert_eq!(
		env.notice_args("play.now_playing"),
		Some(vec![("title", title(&b))])
	);
	assert_eq!(env.playback()[0].item.key, b);
	assert_eq!(env.queue_ids(), vec![c]);
	assert!(!disconnected(&env.audio));
}

#[tokio::test]
async fn track_end_with_empty_queue_leaves_and_clears_state() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);

	env.play(&watch_url(&a));
	wait_until("再生の開始", || env.has_notice("play.now_playing")).await;
	assert_eq!(env.playback().len(), 1);

	end_track(&env, &a).await;
	wait_until("退出", || disconnected(&env.audio)).await;

	assert!(env.playback().is_empty());
	assert!(env.queue_ids().is_empty());
}

/// 再生中に別のテキストチャンネルで `?p` を受けたら、以後の通知 (再生の終了など) をそのチャンネルへ送り、
/// `playback_state` の通知先も替えること。
#[tokio::test]
async fn play_from_another_text_channel_moves_notifications() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_videos(&[&a, &b]);
	let other = ChannelId::new(text().get() + 1);

	env.play(&watch_url(&a));
	wait_until("再生の開始", || env.has_notice("play.now_playing")).await;
	let mut message = play_message(&watch_url(&b), Some(voice()));
	if let GuildMessage::Command { context, .. } = &mut message {
		context.text_channel = other;
	}
	env.handle().try_send(message).unwrap();
	wait_until("追加の通知", || env.has_notice("play.queued")).await;
	env.barrier().await;
	assert_eq!(env.playback()[0].text_channel_id, other);

	end_track(&env, &a).await;
	wait_until("2 曲目の再生", || {
		env.count_notice("play.now_playing") == 2
	})
	.await;
	end_track(&env, &b).await;
	wait_until("再生の終了の通知", || {
		env.has_notice("play.completed")
	})
	.await;
	env.barrier().await;

	let channel_of = |key: &str| {
		env.notices()
			.into_iter()
			.filter(|(_, notice)| notice.key == key)
			.map(|(channel, _)| channel)
			.collect::<Vec<_>>()
	};
	assert_eq!(channel_of("play.queued"), vec![other]);
	assert_eq!(channel_of("play.now_playing"), vec![text(), other]);
	assert_eq!(channel_of("play.completed"), vec![other]);
}

/// 最後の曲を再生し終えると、退出の後に再生の終了を 1 回だけ通知すること。
#[tokio::test]
async fn last_track_end_notifies_completed() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);

	env.play(&watch_url(&a));
	wait_until("再生の開始", || env.has_notice("play.now_playing")).await;
	assert!(!env.has_notice("play.completed"));

	end_track(&env, &a).await;
	wait_until("退出", || disconnected(&env.audio)).await;
	wait_until("再生の終了の通知", || {
		env.has_notice("play.completed")
	})
	.await;
	env.barrier().await;

	// 目印 (`barrier`) も通知を出すため、最後の通知ではなく再生の終了の通知を探して見る
	assert_eq!(env.count_notice("play.completed"), 1);
	assert_eq!(
		env.notices()
			.into_iter()
			.find(|(_, notice)| notice.key == "play.completed"),
		Some((
			text(),
			Notice {
				key: "play.completed",
				args: vec![],
				card: None,
				lists: vec![],
			}
		))
	);
}

#[tokio::test]
async fn finished_track_is_recorded_in_history() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);

	env.play(&watch_url(&a));
	wait_until("再生の開始", || env.has_notice("play.now_playing")).await;
	assert!(env.history().is_empty());
	end_track(&env, &a).await;
	wait_until("退出", || disconnected(&env.audio)).await;

	let history = env.history();
	assert_eq!(history.len(), 1);
	assert_eq!(
		history[0].item,
		NewQueueItem {
			key: a.clone(),
			title: title(&a),
			duration_s: Some(10),
			requester_id: UserId::new(USER),
		}
	);
	assert!(history[0].played_at > 0);
}

#[tokio::test]
async fn loop_appends_finished_track_to_tail() {
	let env = Env::new();
	env.write(|c| settings::set_loop(c, guild(), true)).await;
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);

	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	end_track(&env, &a).await;
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;

	assert_eq!(env.queue_ids(), vec![a.clone()]);
	assert_eq!(env.playback()[0].item.key, b);
	assert_eq!(env.history().len(), 1);
	assert!(!disconnected(&env.audio));
}

/// 先読みの解決中に前の曲が終わっても、次の曲は 1 回だけ再生すること。
///
/// - 今の曲が同じ曲の解決を待っていれば、先に届いた方 (先読みか通常の解決) で始め、後の結果は捨てる
#[tokio::test]
async fn prefetch_result_starts_waiting_track_once() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.resolver.hold(&b);
	env.set_playlist(&[&a, &b]);

	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	wait_until("2 曲目の先読みの開始", || {
		env.resolver
			.resolve_calls()
			.contains(&(b.clone(), Priority::Prefetch))
	})
	.await;
	end_track(&env, &a).await;
	wait_until("2 曲目の通常の解決の開始", || {
		env.resolver
			.resolve_calls()
			.contains(&(b.clone(), Priority::Interactive))
	})
	.await;
	env.barrier().await;

	env.resolver.release(&b);
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;
	let played: Vec<TrackKey> = plays(&env.audio)
		.into_iter()
		.map(|request| request.key)
		.collect();
	assert_eq!(played, vec![a, b]);
}

#[tokio::test]
async fn prefetch_resolves_next_two_with_prefetch_priority() {
	let env = Env::new();
	let (a, b, c, d) = (vid('a'), vid('b'), vid('c'), vid('d'));
	env.set_playlist(&[&a, &b, &c, &d]);

	env.play(PLAYLIST_URL);
	wait_until("2 曲目まで先読み", || {
		env.resolver
			.resolve_calls()
			.contains(&(c.clone(), Priority::Prefetch))
	})
	.await;
	env.barrier().await;

	// 再生中の曲の次から 2 曲だけを、1 曲ずつ先読みの優先度で解決する
	assert_eq!(
		env.resolver.resolve_calls(),
		vec![
			(a.clone(), Priority::Interactive),
			(b.clone(), Priority::Prefetch),
			(c.clone(), Priority::Prefetch),
		]
	);

	// 曲が進むと、先読みの範囲も 1 曲進む。解決済みの曲は解決し直さない
	end_track(&env, &a).await;
	wait_until("3 曲目の先読み", || {
		env.resolver
			.resolve_calls()
			.contains(&(d.clone(), Priority::Prefetch))
	})
	.await;
	env.barrier().await;
	assert_eq!(
		env.resolver.resolve_calls(),
		vec![
			(a, Priority::Interactive),
			(b, Priority::Prefetch),
			(c, Priority::Prefetch),
			(d, Priority::Prefetch),
		]
	);
}

#[tokio::test]
async fn next_track_is_preloaded() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);

	env.play(PLAYLIST_URL);
	wait_until("次の曲の準備", || !preloads(&env.audio).is_empty()).await;
	assert_eq!(preloads(&env.audio), vec![expected_request(&env, &b)]);
	let track_b = track_for(&env.audio, &b).unwrap();

	end_track(&env, &a).await;
	wait_until("準備済みの曲の開始", || {
		env.audio
			.calls()
			.contains(&AudioCall::StartPreloaded(track_b))
	})
	.await;
	wait_until("2 曲目の通知", || {
		env.count_notice("play.now_playing") == 2
	})
	.await;

	// 準備済みの曲を使い、作り直さない
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &a)]);
	assert_eq!(
		env.notice_args("play.now_playing"),
		Some(vec![("title", title(&b))])
	);
	assert_eq!(env.playback()[0].item.key, b);
}

/// PipeInput で再生する次の曲 (https 以外の配信) は準備 (`preload`) せず、解決の結果だけを持って再生に使うこと。
///
/// - 準備すると yt-dlp を起動し、今の曲が終わるまでプロセスと接続を持ち続けるため
#[tokio::test]
async fn pipe_track_is_not_preloaded_but_reuses_resolve() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	let mut hls = stream(&b);
	hls.protocol = "m3u8_native".to_string();
	env.resolver.set_result(&b, Ok(hls.clone()));

	env.play(PLAYLIST_URL);
	wait_until("次の曲の先読み", || {
		env.resolver.resolve_count(&b) == 1
	})
	.await;
	env.barrier().await;
	assert!(
		preloads(&env.audio).is_empty(),
		"PipeInput の曲は準備しない"
	);

	end_track(&env, &a).await;
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;
	let expected = PlayRequest {
		key: b.clone(),
		stream: Some(hls),
		use_pipe: true,
		..expected_request(&env, &b)
	};
	assert_eq!(plays(&env.audio).last(), Some(&expected));
	assert_eq!(env.resolver.resolve_count(&b), 1, "解決し直さない");
}

#[tokio::test]
async fn stale_resolve_result_is_ignored() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);
	env.resolver.set_search("song", Ok(meta(&a)));
	env.resolver.hold(&a);
	let mut stale = stream(&a);
	stale.url = "http://localhost/stale".to_string();

	env.play("song");
	wait_until("解決の開始", || {
		env.resolver
			.resolve_calls()
			.contains(&(a.clone(), Priority::Interactive))
	})
	.await;

	// 解決待ちの間に、古い世代の結果が届いても再生を始めない
	env.handle()
		.try_send(GuildMessage::Resolved {
			generation: 0,
			key: a.clone(),
			result: Ok(stale.clone()),
		})
		.unwrap();
	env.barrier().await;
	assert!(plays(&env.audio).is_empty());

	env.resolver.release(&a);
	wait_until("再生の開始", || env.has_notice("play.now_playing")).await;
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &a)]);

	// 再生中に遅れて届いた結果は、どの世代の値でも 2 回目の再生を始めない
	for generation in 0..4 {
		env.handle()
			.try_send(GuildMessage::Resolved {
				generation,
				key: a.clone(),
				result: Ok(stale.clone()),
			})
			.unwrap();
	}
	env.barrier().await;
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &a)]);
}

/// 接続を待つ間に検索で入った曲は、接続の完了を待たずに解決を始め、接続の後にその結果で再生すること。
#[tokio::test]
async fn search_resolves_while_connecting() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);
	env.resolver.set_search("song", Ok(meta(&a)));
	env.audio.hold_connect();

	env.play("song");
	wait_until("接続を待つ間の解決", || {
		env.resolver
			.resolve_calls()
			.contains(&(a.clone(), Priority::Interactive))
	})
	.await;
	env.barrier().await;
	assert!(plays(&env.audio).is_empty(), "接続の前には再生しない");

	env.audio.release_connect();
	wait_until("再生の開始", || started(&env.audio, &a)).await;
	env.barrier().await;
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &a)]);
	assert_eq!(
		env.resolver.resolve_count(&a),
		1,
		"接続の後に解決し直さない"
	);
}

/// 接続を待つ間に解決が終わった曲は、取得先への接続を 1 回だけ温めること。接続の後の曲では温めない。
///
/// - 動画 URL (問い合わせの解決結果) と、検索の後の先行の解決の結果の両方で温める
#[tokio::test]
async fn resolved_track_warms_up_while_connecting() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_videos(&[&a, &b]);
	env.audio.hold_connect();

	env.play(&watch_url(&a));
	wait_until("接続を待つ間の温め", || {
		warm_ups(&env.audio) == vec![a.clone()]
	})
	.await;
	env.barrier().await;
	assert!(plays(&env.audio).is_empty(), "接続の前には再生しない");
	env.audio.release_connect();
	wait_until("再生の開始", || started(&env.audio, &a)).await;
	env.barrier().await;

	// 接続の後に入れた曲は温めない
	env.play(&watch_url(&b));
	env.barrier().await;
	assert_eq!(warm_ups(&env.audio), vec![a.clone()]);
}

/// 検索の後の先行の解決が接続より先に終わったら、その曲の取得先への接続を温めること。
#[tokio::test]
async fn early_resolve_warms_up_while_connecting() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);
	env.resolver.set_search("song", Ok(meta(&a)));
	env.audio.hold_connect();

	env.play("song");
	wait_until("先行の解決の後の温め", || {
		warm_ups(&env.audio) == vec![a.clone()]
	})
	.await;
	env.audio.release_connect();
	wait_until("再生の開始", || started(&env.audio, &a)).await;
	env.barrier().await;
	assert_eq!(warm_ups(&env.audio), vec![a.clone()]);
}

/// `warm_up` に渡された曲を、呼ばれた順に返す。
fn warm_ups(audio: &FakeAudio) -> Vec<TrackKey> {
	audio
		.calls()
		.into_iter()
		.filter_map(|call| match call {
			AudioCall::WarmUp(key) => Some(key),
			_ => None,
		})
		.collect()
}

/// 接続を待つ間に始めた解決が接続の後も終わっていなければ、解決を重ねずにその結果を待って再生すること。
#[tokio::test]
async fn playlist_first_track_waits_for_resolve_started_while_connecting() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.resolver.hold(&a);
	env.audio.hold_connect();

	env.play(PLAYLIST_URL);
	wait_until("接続を待つ間の解決", || {
		env.resolver
			.resolve_calls()
			.contains(&(a.clone(), Priority::Interactive))
	})
	.await;
	env.audio.release_connect();
	// 接続の後に 1 曲目を今の曲にした (再生状態を書いた)
	wait_until("1 曲目の取り出し", || !env.playback().is_empty()).await;
	env.barrier().await;
	assert!(plays(&env.audio).is_empty());
	assert_eq!(env.resolver.resolve_count(&a), 1, "解決を重ねない");

	env.resolver.release(&a);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &a)]);
	assert_eq!(env.resolver.resolve_count(&a), 1);
}

#[tokio::test]
async fn full_mailbox_returns_busy_without_blocking() {
	let env = Env::new();
	let handle = env.handle();
	let capacity = env.config.limits.actor_mailbox;

	// 現在のスレッドで動くランタイムなので、譲るまでアクターはメールボックスを読まない
	for _ in 0..capacity {
		handle
			.try_send(GuildMessage::Tick(TickKind::Position))
			.unwrap();
	}
	let begin = Instant::now();
	let result = handle.try_send(GuildMessage::Tick(TickKind::Position));
	assert_eq!(result, Err(GuildBusy));
	assert!(begin.elapsed() < Duration::from_secs(1));

	// 譲るとアクターが読み進め、また送れるようになる
	wait_until("メールボックスの空き", || {
		handle
			.try_send(GuildMessage::Tick(TickKind::Position))
			.is_ok()
	})
	.await;
}

#[tokio::test(start_paused = true)]
async fn slow_resolve_notifies_after_threshold() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);
	env.resolver.hold(&a);
	let threshold = Duration::from_secs(env.config.playback.slow_notice_secs);

	env.play(&watch_url(&a));
	wait_until("準備中の通知と接続", || {
		env.has_notice("play.preparing") && !env.audio.calls().is_empty()
	})
	.await;
	settle().await;

	tokio::time::advance(threshold - Duration::from_secs(1)).await;
	settle().await;
	assert!(!env.has_notice("play.slow"));

	tokio::time::advance(Duration::from_secs(1)).await;
	wait_until("遅延の通知", || env.has_notice("play.slow")).await;
	assert!(env
		.notices()
		.iter()
		.any(|(channel, n)| *channel == text() && n.key == "play.slow"));

	env.resolver.release(&a);
	wait_until("再生の開始", || env.has_notice("play.now_playing")).await;
	assert_eq!(
		env.notice_keys(),
		vec!["play.preparing", "play.slow", "play.now_playing"]
	);
}

#[tokio::test(start_paused = true)]
async fn idle_actor_stops_and_is_respawned() {
	let env = Env::new();
	let handle = env.handle();
	settle().await;
	let idle = Duration::from_secs(env.config.limits.actor_idle_timeout_secs);

	tokio::time::advance(idle - Duration::from_secs(1)).await;
	settle().await;
	assert!(env.registry.contains(guild()));

	tokio::time::advance(Duration::from_secs(1)).await;
	wait_until("アクターの終了", || !env.registry.contains(guild())).await;

	// 終了したアクターのハンドルで送っても、作り直したアクターが受け取る
	let a = vid('a');
	env.set_videos(&[&a]);
	handle
		.try_send(play_message(&watch_url(&a), Some(voice())))
		.unwrap();
	assert!(env.registry.contains(guild()));
	wait_until("再生の開始", || env.has_notice("play.now_playing")).await;
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &a)]);
}

/// 最初のセッションの番号。アクターは 0 から数え、Idle から接続を始めるたびに 1 つ進める。
const FIRST_SESSION: u64 = 1;

/// 最初のセッションを接続の失敗で終わらせる。
/// - `first` の問い合わせは保留したままにする (接続の失敗で止められ、自然には届かない)
/// - 前のセッションの結果は、試験側から `FIRST_SESSION` を付けて送り込んで再現する
async fn fail_first_session(env: &Env, first: &TrackKey) {
	env.resolver.hold(first);
	env.audio.fail_next(AudioOp::Connect, AudioError::Timeout);
	env.play(&watch_url(first));
	wait_until("接続の失敗の通知", || {
		env.has_notice("error.connect_failed")
	})
	.await;
	env.barrier().await;
}

fn connects(audio: &FakeAudio) -> usize {
	audio
		.calls()
		.iter()
		.filter(|call| matches!(call, AudioCall::Connect { .. }))
		.count()
}

/// 2 回目の `?p` を、問い合わせを保留して送る。接続の完了まで処理させる。
async fn start_second_session(env: &Env, second: &TrackKey) {
	env.resolver.hold(second);
	env.play(&watch_url(second));
	wait_until("2 回目の接続と問い合わせ", || {
		connects(&env.audio) == 2
			&& env
				.resolver
				.resolve_calls()
				.contains(&(second.clone(), Priority::Interactive))
	})
	.await;
	env.barrier().await;
}

#[tokio::test]
async fn stale_query_result_from_previous_session_is_not_queued() {
	let env = Env::new();
	let (x, y) = (vid('x'), vid('y'));
	env.set_videos(&[&x, &y]);
	fail_first_session(&env, &x).await;
	start_second_session(&env, &y).await;

	// 接続の失敗の前にメールボックスへ入っていた、前のセッションの結果が遅れて届いた形
	env.handle()
		.try_send(GuildMessage::QueryResolved {
			session: FIRST_SESSION,
			context: context(Some(voice())),
			kind: LookupKind::Video,
			result: Ok(QueryResult::Video(stream(&x))),
		})
		.unwrap();
	env.barrier().await;
	assert!(env.queue_ids().is_empty());
	assert!(plays(&env.audio).is_empty());
	assert!(!env.has_notice("play.queued"));

	env.resolver.release(&y);
	wait_until("2 回目の曲の再生", || {
		env.has_notice("play.now_playing")
	})
	.await;
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &y)]);
	assert!(env.queue_ids().is_empty());
}

#[tokio::test]
async fn stale_failed_query_does_not_cancel_pending_play() {
	let env = Env::new();
	let (x, y) = (vid('x'), vid('y'));
	env.set_videos(&[&x, &y]);
	fail_first_session(&env, &x).await;
	start_second_session(&env, &y).await;

	// 前のセッションの失敗の結果で、今のセッションの問い合わせ待ちを消さない (退出しない)
	env.handle()
		.try_send(GuildMessage::QueryResolved {
			session: FIRST_SESSION,
			context: context(Some(voice())),
			kind: LookupKind::Video,
			result: Err(ResolveError::Timeout),
		})
		.unwrap();
	env.barrier().await;
	assert!(!disconnected(&env.audio));
	assert!(!env.has_notice("error.lookup_timeout"));

	env.resolver.release(&y);
	wait_until("2 回目の曲の再生", || {
		env.has_notice("play.now_playing")
	})
	.await;
	assert_eq!(plays(&env.audio), vec![expected_request(&env, &y)]);
	assert!(!disconnected(&env.audio));
}

#[tokio::test]
async fn stale_prefetch_result_from_previous_session_is_ignored() {
	let env = Env::new();
	let x = vid('x');
	env.set_videos(&[&x]);
	fail_first_session(&env, &x).await;

	let (a, b, c) = (vid('a'), vid('b'), vid('c'));
	env.set_playlist(&[&a, &b, &c]);
	env.resolver.hold(&b);
	env.play(PLAYLIST_URL);
	wait_until("次の曲の先読み", || {
		env.resolver
			.resolve_calls()
			.contains(&(b.clone(), Priority::Prefetch))
	})
	.await;

	// 前のセッションの先読みの結果で、今の解決中の記録を消さない (先読みは 1 曲ずつのまま)
	env.handle()
		.try_send(GuildMessage::Prefetched {
			session: FIRST_SESSION,
			key: b.clone(),
			result: Err(ResolveError::Timeout),
		})
		.unwrap();
	env.barrier().await;
	assert!(!env
		.resolver
		.resolve_calls()
		.contains(&(c.clone(), Priority::Prefetch)));

	// 今のセッションの結果は受け取り、先読みを進める
	env.resolver.release(&b);
	wait_until("2 曲目の先読み", || {
		env.resolver
			.resolve_calls()
			.contains(&(c.clone(), Priority::Prefetch))
	})
	.await;
	wait_until("次の曲の準備", || !preloads(&env.audio).is_empty()).await;
	assert_eq!(preloads(&env.audio), vec![expected_request(&env, &b)]);
}

#[tokio::test(start_paused = true)]
async fn preparing_message_is_replaced_by_now_playing() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);

	env.play(&watch_url(&a));
	wait_until("再生中の通知", || env.notifier.log().len() == 2).await;

	assert_eq!(
		env.notifier.log(),
		vec![
			Sent {
				id: 1,
				key: "play.preparing"
			},
			Edited {
				target: 1,
				key: "play.now_playing"
			}
		]
	);
	let Some(Card::NowPlaying(card)) = env.notifier.card_of(1) else {
		panic!("再生中のカードが無い");
	};
	assert_eq!(card.waiting, 0);
	assert_eq!(card.key, a);
	assert_eq!(card.title, title(&a));
	assert_eq!(card.requester, UserId::new(USER));
}

/// 準備中の間の、別の人のコマンドへの応答 (`?vol`、別のチャンネルからの操作) は準備中のメッセージを置き換えず、
/// 再生の開始だけが置き換えること。
#[tokio::test(start_paused = true)]
async fn replies_during_preparing_do_not_replace_preparing_message() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);
	env.resolver.hold(&a);

	env.play(&watch_url(&a));
	wait_until("解決の開始", || env.resolver.resolve_count(&a) > 0).await;
	env.send(GuildCommand::SetVolume { percent: 50 });
	wait_until("音量の応答", || env.has_notice("control.volume")).await;
	env.send_from(GuildCommand::Pause, Some(ChannelId::new(VOICE + 1)));
	wait_until("別のチャンネルの応答", || {
		env.has_notice("error.not_same_channel")
	})
	.await;
	env.resolver.release(&a);
	wait_until("再生中の通知", || env.has_notice("play.now_playing")).await;

	assert_eq!(
		env.notifier.log(),
		vec![
			Sent {
				id: 1,
				key: "play.preparing"
			},
			Sent {
				id: 2,
				key: "control.volume"
			},
			Sent {
				id: 3,
				key: "error.not_same_channel"
			},
			Edited {
				target: 1,
				key: "play.now_playing"
			}
		]
	);
}

#[tokio::test(start_paused = true)]
async fn slow_edits_preparing_message() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);
	env.resolver.hold(&a);
	let threshold = Duration::from_secs(env.config.playback.slow_notice_secs);

	env.play(&watch_url(&a));
	wait_until("準備中の通知と接続", || {
		env.has_notice("play.preparing") && !env.audio.calls().is_empty()
	})
	.await;
	settle().await;
	tokio::time::advance(threshold).await;
	wait_until("お詫びへの書き換え", || {
		env.notifier.log().len() == 2
	})
	.await;
	env.resolver.release(&a);
	wait_until("再生中への書き換え", || {
		env.notifier.log().len() == 3
	})
	.await;

	assert_eq!(
		env.notifier.log(),
		vec![
			Sent {
				id: 1,
				key: "play.preparing"
			},
			Edited {
				target: 1,
				key: "play.slow"
			},
			Edited {
				target: 1,
				key: "play.now_playing"
			}
		]
	);
}

#[tokio::test(start_paused = true)]
async fn failed_edit_falls_back_to_send() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);
	env.notifier.fail_edits(true);

	env.play(&watch_url(&a));
	wait_until("再生中の通知", || env.notifier.log().len() == 2).await;

	assert_eq!(
		env.notifier.log(),
		vec![
			Sent {
				id: 1,
				key: "play.preparing"
			},
			Sent {
				id: 2,
				key: "play.now_playing"
			}
		]
	);
}

#[tokio::test(start_paused = true)]
async fn now_playing_sent_once_per_track() {
	let env = Env::new();
	let (a, b, c) = (vid('a'), vid('b'), vid('c'));
	env.set_playlist(&[&a, &b, &c]);

	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;
	assert_eq!(env.count_notice("play.now_playing"), 1);

	// 失敗の後の作り直しでは、再生中の通知を増やさない
	let track = track_for(&env.audio, &a).unwrap();
	env.audio
		.emit(AudioEvent::TrackFailed {
			track,
			error: AudioError::Failed("test".to_string()),
		})
		.await;
	wait_until("作り直した再生", || plays(&env.audio).len() == 2).await;
	env.barrier().await;
	assert_eq!(env.count_notice("play.now_playing"), 1);

	// 次の曲では 1 回増える。最初のカードは残りの 2 曲を数え、次のカードは 1 曲を数える
	end_track(&env, &a).await;
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	wait_until("2 曲目の通知", || {
		env.count_notice("play.now_playing") == 2
	})
	.await;
	let cards: Vec<u32> = env
		.notices()
		.into_iter()
		.filter_map(|(_, n)| n.card.and_then(|c| c.waiting()))
		.collect();
	assert_eq!(cards, vec![2, 1]);
}

/// ライブ配信の解決結果を返す。
fn live_stream(id: &TrackKey) -> watapachi_bot::domain::ResolvedStream {
	let mut live = stream(id);
	live.is_live = true;
	live
}

#[tokio::test]
async fn live_url_is_refused_without_queueing() {
	let env = Env::new();
	let a = vid('a');
	env.resolver.set_result(&a, Ok(live_stream(&a)));

	env.play(&watch_url(&a));
	wait_until("ライブ配信を断る通知", || {
		env.has_notice("error.live_unsupported")
	})
	.await;
	wait_until("退出", || disconnected(&env.audio)).await;
	env.barrier().await;

	assert!(plays(&env.audio).is_empty());
	assert!(preloads(&env.audio).is_empty());
	assert!(env.queue_ids().is_empty());
	assert!(env.playback().is_empty());
	// 1 曲も取り出していないので、再生の終了は通知しない
	assert!(!env.has_notice("play.completed"));
}

#[tokio::test]
async fn live_track_in_queue_is_skipped_as_track_specific() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.resolver.set_result(&a, Ok(live_stream(&a)));

	env.play(PLAYLIST_URL);
	wait_until("次の曲の再生", || started(&env.audio, &b)).await;

	assert_eq!(plays(&env.audio), vec![expected_request(&env, &b)]);
	assert_eq!(env.count_notice("error.live_skipped"), 1);
	assert_eq!(
		env.notice_args("error.live_skipped"),
		Some(vec![("title", title(&a))])
	);
	assert!(plays(&env.audio).iter().all(|request| !request.use_pipe));
}

#[tokio::test]
async fn live_track_is_not_preloaded_and_is_skipped_when_reached() {
	let env = Env::new();
	let (a, b, c) = (vid('a'), vid('b'), vid('c'));
	env.set_playlist(&[&a, &b, &c]);
	env.resolver.set_result(&b, Ok(live_stream(&b)));

	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	wait_until("ライブ配信の先読みの解決", || {
		env.resolver.resolve_count(&b) >= 1
	})
	.await;
	settle().await;
	assert!(preloads(&env.audio).iter().all(|request| request.key != b));

	end_track(&env, &a).await;
	wait_until("3 曲目の再生", || started(&env.audio, &c)).await;
	assert!(!started(&env.audio, &b));
	assert_eq!(env.count_notice("error.live_skipped"), 1);
}

/// 囲みと空白だけの `?p` (`<>`、`< >`) は、検索も接続もせずに断ること。
#[tokio::test]
async fn empty_query_is_refused_without_searching() {
	let env = Env::new();

	env.play("<>");
	env.play("< >");
	wait_until("空の検索語を断る通知", || {
		env.count_notice("error.lookup_search_empty") == 2
	})
	.await;
	env.barrier().await;

	assert!(env.audio.calls().is_empty());
	assert!(!env.has_notice("play.preparing"));
	assert!(env.queue_ids().is_empty());
}

/// ループ中に 1 曲だけのキューの曲が終わると、末尾へ戻した同じ曲を続けて再生すること
/// (終わった曲の記録と次の曲の取り出しを 1 回の書き込みで行っても、戻してから取り出す順を保つ)。
#[tokio::test]
async fn loop_with_single_track_replays_it() {
	let env = Env::new();
	env.write(|c| settings::set_loop(c, guild(), true)).await;
	let a = vid('a');
	env.set_videos(&[&a]);

	env.play(&watch_url(&a));
	wait_until("1 回目の再生", || started(&env.audio, &a)).await;
	// 1 曲だけのループでも、次の周の同じ曲を準備しておく
	wait_until("次の周の準備", || {
		preloads(&env.audio).iter().any(|r| r.key == a)
	})
	.await;
	env.barrier().await;
	// `end_track` は曲の最後の識別子 (準備した方) を選ぶため、再生中の 1 つ目を直に終える
	env.audio
		.emit(AudioEvent::TrackEnded { track: TrackId(1) })
		.await;
	wait_until("2 回目の再生", || {
		env.audio
			.calls()
			.iter()
			.any(|call| matches!(call, AudioCall::StartPreloaded(_)))
	})
	.await;
	env.barrier().await;

	// 2 周目は準備した曲で始め、作り直さない
	assert_eq!(plays(&env.audio).iter().filter(|r| r.key == a).count(), 1);
	assert!(env.queue_ids().is_empty());
	assert_eq!(env.playback()[0].item.key, a);
	assert_eq!(env.history().len(), 1);
	assert!(!disconnected(&env.audio));
}

/// 履歴の書き込みに失敗しても、次の曲へ進むこと (記録の失敗は取り出しを巻き込まない)。
#[tokio::test]
async fn history_failure_does_not_stop_next_track() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);
	env.play(PLAYLIST_URL);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.barrier().await;
	env.write(|c| {
		c.execute_batch(
			"CREATE TRIGGER fail_history_insert BEFORE INSERT ON history
			 BEGIN SELECT RAISE(ABORT, 'test'); END;",
		)?;
		Ok(())
	})
	.await;

	end_track(&env, &a).await;
	wait_until("2 曲目の再生", || started(&env.audio, &b)).await;
	env.barrier().await;

	assert!(env.history().is_empty());
	assert!(env.queue_ids().is_empty());
	assert_eq!(env.playback()[0].item.key, b);
}

/// 試験の SoundCloud の曲 (ページの形)。
const SC_TRACK_A: &str = "https://soundcloud.com/artist/world-on-fire-1";
/// 試験の SoundCloud の曲 (ページの形)。
const SC_TRACK_B: &str = "https://soundcloud.com/artist/second-song";
/// 試験の SoundCloud の曲 (番号の形)。
const SC_API_TRACK: &str = "https://api-v2.soundcloud.com/tracks/1378971022";
/// 試験の SoundCloud のプレイリスト。
const SC_PLAYLIST: &str = "https://soundcloud.com/artist/sets/list";
/// 試験の SoundCloud の短縮リンク。
const SC_SHORT_LINK: &str = "https://on.soundcloud.com/AbCd1";
/// 番号の形の曲の、解決で分かった曲のページ。
const SC_API_PAGE: &str = "https://soundcloud.com/artist/api-song";
/// 解決で分かった長さ。
const SC_DURATION: u32 = 200;

/// SoundCloud の曲の識別子。
fn sc_key(url: &str) -> TrackKey {
	TrackKey(url.to_owned())
}

/// 解決で分かる SoundCloud の曲の題名。
fn sc_title(key: &TrackKey) -> String {
	format!("Resolved {}", key.0)
}

/// SoundCloud の HLS の曲の解決結果。`index` が None なら目録を作れなかった曲。
fn sc_stream(key: &TrackKey, index: Option<Arc<HlsIndex>>) -> ResolvedStream {
	ResolvedStream {
		title: sc_title(key),
		duration_s: Some(SC_DURATION),
		format_id: "hls_aac_160k".to_string(),
		protocol: "m3u8_native".to_string(),
		hls: index,
		..stream(key)
	}
}

/// 試験の HLS の配信を立て、目録を作る。配信は目録の URL の先として残しておく。
async fn hls_index() -> (HlsServer, Arc<HlsIndex>) {
	// 別の試験が先に入れていれば Err が返るが、入っていることに変わりはない
	let _ = rustls::crypto::ring::default_provider().install_default();
	let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/hls");
	let server = HlsServer::start_fixture(&dir.to_string_lossy(), None).await;
	let client = reqwest::Client::builder()
		.redirect(reqwest::redirect::Policy::none())
		.build()
		.unwrap();
	let config = SoundCloudConfig {
		segment_hosts: vec![TEST_HOST.to_owned()],
		..SoundCloudConfig::default()
	};
	let index = build_index(
		&client,
		server.playlist(),
		&HlsSourceConfig::from(&config),
		None,
		None,
	)
	.await
	.unwrap();
	(server, Arc::new(index))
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

/// 再生中のカードを通知の順に返す。
fn now_playing_cards(env: &Env) -> Vec<TrackCard> {
	env.notices()
		.into_iter()
		.filter(|(_, n)| n.key == "play.now_playing")
		.filter_map(|(_, n)| match n.card {
			Some(Card::NowPlaying(card)) => Some(card),
			_ => None,
		})
		.collect()
}

/// 目録を持つ SoundCloud の曲は、`protocol` が https でなくても PipeInput にせず、次の曲なら準備 (`preload`) すること。
#[tokio::test]
async fn soundcloud_stream_with_index_is_not_piped() {
	let env = Env::new();
	let (_server, index) = hls_index().await;
	let (a, b) = (sc_key(SC_TRACK_A), sc_key(SC_TRACK_B));
	env.resolver
		.set_result(&a, Ok(sc_stream(&a, Some(Arc::clone(&index)))));
	env.resolver
		.set_result(&b, Ok(sc_stream(&b, Some(Arc::clone(&index)))));

	env.play(SC_TRACK_A);
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;
	env.play(SC_TRACK_B);
	wait_until("2 曲目の準備", || !preloads(&env.audio).is_empty()).await;
	env.barrier().await;

	let played = plays(&env.audio);
	assert_eq!(played.len(), 1);
	assert_eq!(played[0].key, a);
	assert!(!played[0].use_pipe, "目録を持つ曲は PipeInput にしない");
	assert!(
		played[0]
			.stream
			.as_ref()
			.and_then(|stream| stream.hls.as_ref())
			.is_some(),
		"目録を入力の層へ渡す"
	);
	let preloaded = preloads(&env.audio);
	assert_eq!(preloaded.len(), 1);
	assert_eq!(preloaded[0].key, b);
	assert!(!preloaded[0].use_pipe);
}

/// 目録を作れなかった SoundCloud の HLS の曲 (`hls` が None) は、今までどおり PipeInput で再生すること。
#[tokio::test]
async fn soundcloud_stream_without_index_is_piped() {
	let env = Env::new();
	let a = sc_key(SC_TRACK_A);
	env.resolver.set_result(&a, Ok(sc_stream(&a, None)));

	env.play(SC_TRACK_A);
	wait_until("再生", || started(&env.audio, &a)).await;
	env.barrier().await;

	let played = plays(&env.audio);
	assert_eq!(played.len(), 1);
	assert!(played[0].use_pipe, "目録の無い HLS の曲は PipeInput にする");
}

/// 2 回目の失敗の後の PipeInput の段は、SoundCloud の曲にも使うこと (識別子のまま、先頭から)。
#[tokio::test]
async fn soundcloud_failure_falls_back_to_pipe_with_key_url() {
	let env = Env::new();
	let (_server, index) = hls_index().await;
	let a = sc_key(SC_TRACK_A);
	env.resolver.set_result(&a, Ok(sc_stream(&a, Some(index))));

	env.play(SC_TRACK_A);
	wait_until("再生", || started(&env.audio, &a)).await;
	env.barrier().await;
	fail_track(&env, &a).await;
	wait_until("1 回目の再開", || plays(&env.audio).len() == 2).await;
	env.barrier().await;
	assert!(
		!plays(&env.audio)[1].use_pipe,
		"1 回目は取り直して同じ入力で再開する"
	);
	fail_track(&env, &a).await;
	wait_until("2 回目の再開", || plays(&env.audio).len() == 3).await;
	env.barrier().await;

	let last = plays(&env.audio).pop().unwrap();
	assert_eq!(last.key, a, "PipeInput には識別子の URL を渡す");
	assert!(last.use_pipe);
	assert_eq!(last.start_at, Duration::ZERO);
	assert!(env.has_notice("play.pipe_fallback"));
	assert!(!env.has_notice("error.track_skipped"));
	// 1 回目の再開は目録を作る取り直し、PipeInput の段は目録を作らない取り直し (同じ形式)
	let format = Some("hls_aac_160k".to_string());
	assert_eq!(
		env.resolver.refresh_calls(),
		vec![(a.clone(), format.clone())]
	);
	assert_eq!(
		env.resolver.refresh_without_index_calls(),
		vec![(a.clone(), format)]
	);
}

/// PipeInput で再生中の SoundCloud の曲は、回復の再接続の後も目録を作らずに取り直すこと。
///
/// - 再生を始めると取り直しの指定は下りるが、PipeInput の曲には目録が要らないため
#[tokio::test]
async fn piped_soundcloud_track_rejoins_without_index() {
	let env = Env::new();
	let (_server, index) = hls_index().await;
	let a = sc_key(SC_TRACK_A);
	env.resolver.set_result(&a, Ok(sc_stream(&a, Some(index))));

	env.play(SC_TRACK_A);
	wait_until("再生", || started(&env.audio, &a)).await;
	env.barrier().await;
	fail_track(&env, &a).await;
	wait_until("1 回目の再開", || plays(&env.audio).len() == 2).await;
	env.barrier().await;
	fail_track(&env, &a).await;
	wait_until("PipeInput の段", || plays(&env.audio).len() == 3).await;
	env.barrier().await;
	assert!(plays(&env.audio)[2].use_pipe);

	env.audio
		.emit(AudioEvent::Disconnected {
			reason: DisconnectKind::Lost,
		})
		.await;
	wait_until("回復の再接続", || {
		connects(&env.audio) == 2 && plays(&env.audio).len() == 4
	})
	.await;
	env.barrier().await;

	let format = Some("hls_aac_160k".to_string());
	assert_eq!(
		env.resolver.refresh_without_index_calls(),
		vec![(a.clone(), format.clone()), (a.clone(), format)],
		"回復の取り直しも目録を作らない"
	);
	assert_eq!(env.resolver.refresh_calls().len(), 1);
	assert!(plays(&env.audio)[3].use_pipe, "回復の後も PipeInput で流す");
}

/// プレイリストの SoundCloud の曲は、仮の題名と不明の長さを、再生の開始で解決の値に替えること。
///
/// - 解決済みのストリームで始める曲 (1 曲目) と、準備済みの曲 (2 曲目) の両方で替える
/// - 再生中の通知・カード・履歴に出す
/// - 番号の形の曲は、解決で分かった曲のページの URL をカードへ渡す
#[tokio::test]
async fn soundcloud_title_and_duration_are_replaced_on_start() {
	let env = Env::new();
	let (_server, index) = hls_index().await;
	let (a, b) = (sc_key(SC_TRACK_A), sc_key(SC_API_TRACK));
	let provisional_a = "world-on-fire-1".to_string();
	let provisional_b = "題名を読み込み中".to_string();
	env.resolver
		.set_result(&a, Ok(sc_stream(&a, Some(Arc::clone(&index)))));
	env.resolver.set_result(
		&b,
		Ok(ResolvedStream {
			webpage_url: Some(SC_API_PAGE.to_string()),
			..sc_stream(&b, Some(index))
		}),
	);
	env.resolver.set_playlist(
		SC_PLAYLIST,
		Ok(PlaylistMeta {
			title: Some("list".to_string()),
			entries: vec![
				TrackMeta {
					key: a.clone(),
					title: provisional_a,
					duration_s: None,
					thumbnail: None,
				},
				TrackMeta {
					key: b.clone(),
					title: provisional_b,
					duration_s: None,
					thumbnail: None,
				},
			],
			truncated: false,
		}),
	);

	env.play(SC_PLAYLIST);
	wait_until("1 曲目の再生", || env.has_notice("play.now_playing")).await;
	wait_until("2 曲目の準備", || !preloads(&env.audio).is_empty()).await;
	env.barrier().await;
	assert_eq!(
		env.notice_args("play.now_playing"),
		Some(vec![("title", sc_title(&a))])
	);

	end_track(&env, &a).await;
	wait_until("2 曲目の再生", || {
		env.count_notice("play.now_playing") == 2
	})
	.await;
	wait_until("1 曲目の履歴", || !env.history().is_empty()).await;

	let cards: Vec<(TrackKey, String, Option<u32>, Option<String>)> = now_playing_cards(&env)
		.into_iter()
		.map(|card| (card.key, card.title, card.duration_s, card.webpage_url))
		.collect();
	assert_eq!(
		cards,
		vec![
			(a.clone(), sc_title(&a), Some(SC_DURATION), None),
			(
				b.clone(),
				sc_title(&b),
				Some(SC_DURATION),
				Some(SC_API_PAGE.to_string())
			),
		]
	);
	assert_eq!(
		env.notice_args("play.now_playing"),
		Some(vec![("title", sc_title(&b))])
	);
	let history = env.history();
	assert_eq!(history[0].item.key, a);
	assert_eq!(history[0].item.title, sc_title(&a));
	assert_eq!(history[0].item.duration_s, Some(SC_DURATION));
}

/// YouTube の曲は、解決の題名が一覧の題名と違っても、一覧の題名のまま出すこと。
#[tokio::test]
async fn youtube_title_is_kept_on_start() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);
	env.resolver.set_playlist(
		PLAYLIST_URL,
		Ok(PlaylistMeta {
			title: Some("list".to_string()),
			entries: vec![TrackMeta {
				title: "entry title".to_string(),
				..meta(&a)
			}],
			truncated: false,
		}),
	);
	assert_ne!(stream(&a).title, "entry title", "試験の前提: 題名が違う");

	env.play(PLAYLIST_URL);
	wait_until("再生", || env.has_notice("play.now_playing")).await;

	assert_eq!(
		env.notice_args("play.now_playing"),
		Some(vec![("title", "entry title".to_string())])
	);
	assert_eq!(now_playing_cards(&env)[0].title, "entry title");
}

/// 短縮リンクは行き先を問い合わせてから、曲なら解決して再生すること。
#[tokio::test]
async fn short_link_lookup_resolves_track() {
	let env = Env::new();
	let (_server, index) = hls_index().await;
	let a = sc_key(SC_TRACK_A);
	env.resolver.set_result(&a, Ok(sc_stream(&a, Some(index))));
	env.resolver
		.set_short_link(SC_SHORT_LINK, Ok(Query::Track(a.clone())));

	env.play(SC_SHORT_LINK);
	wait_until("再生", || env.has_notice("play.now_playing")).await;

	assert_eq!(env.resolver.short_link_calls(), vec![SC_SHORT_LINK]);
	assert_eq!(
		env.resolver.resolve_calls(),
		vec![(a.clone(), Priority::Interactive)]
	);
	let played = plays(&env.audio);
	assert_eq!(played.len(), 1);
	assert_eq!(played[0].key, a);
	assert_eq!(env.playback()[0].item.key, a);
}

/// 短縮リンクの行き先がプレイリストなら、ギルドの `playlist_limit` で一覧を取ってキューへ入れること。
///
/// - ギルドの設定を既定と違う値にし、その値で一覧を取ることを確かめる
#[tokio::test]
async fn short_link_lookup_queues_playlist() {
	const GUILD_PLAYLIST_LIMIT: u32 = 2;
	let env = Env::new();
	assert_ne!(
		env.config.defaults.playlist_limit, GUILD_PLAYLIST_LIMIT,
		"試験の前提: 既定と違う上限"
	);
	env.write(|c| settings::set_playlist_limit(c, guild(), GUILD_PLAYLIST_LIMIT))
		.await;
	let (a, b, c) = (
		sc_key(SC_TRACK_A),
		sc_key(SC_TRACK_B),
		sc_key("https://soundcloud.com/artist/third-song"),
	);
	env.set_videos(&[&a, &b, &c]);
	env.resolver.set_playlist(
		SC_PLAYLIST,
		Ok(PlaylistMeta {
			title: Some("list".to_string()),
			entries: vec![meta(&a), meta(&b), meta(&c)],
			truncated: false,
		}),
	);
	env.resolver
		.set_short_link(SC_SHORT_LINK, Ok(Query::Playlist(SC_PLAYLIST.to_string())));

	env.play(SC_SHORT_LINK);
	wait_until("追加の通知", || env.has_notice("play.playlist_queued")).await;
	wait_until("1 曲目の再生", || started(&env.audio, &a)).await;

	assert_eq!(
		env.resolver.playlist_calls(),
		vec![(SC_PLAYLIST.to_string(), GUILD_PLAYLIST_LIMIT)]
	);
	// 上限の 2 件 (a と b) だけを入れ、a を再生している
	assert_eq!(env.queue_ids(), vec![b]);
}

/// 短縮リンクの問い合わせの失敗は、通常の問い合わせの失敗と同じ文面で知らせ、何も再生しないこと。
#[tokio::test]
async fn short_link_failure_uses_lookup_failure_notice() {
	let env = Env::new();
	env.resolver.set_short_link(
		SC_SHORT_LINK,
		Err(ResolveError::Worker {
			code: ResolveErrorCode::NotFound,
			message: String::new(),
		}),
	);

	env.play(SC_SHORT_LINK);
	wait_until("失敗の通知", || {
		env.has_notice("error.lookup_not_found")
	})
	.await;
	env.barrier().await;

	assert!(plays(&env.audio).is_empty());
	assert!(env.resolver.resolve_calls().is_empty());
	assert!(env.queue_ids().is_empty());
}

/// 試験のニコニコ動画の曲。
const NICO_TRACK: &str = "https://www.nicovideo.jp/watch/sm1405937";
/// 試験のニコニコ動画の曲の形式。
const NICO_FORMAT_ID: &str = "audio-aac-64kbps";

/// ニコニコ動画の HLS の曲の解決結果。`index` が None なら目録を作れなかった曲。
fn nico_stream(key: &TrackKey, index: Option<Arc<HlsIndex>>) -> ResolvedStream {
	ResolvedStream {
		format_id: NICO_FORMAT_ID.to_string(),
		..sc_stream(key, index)
	}
}

/// 目録を持つニコニコ動画の曲は PipeInput にせず (`uses_pipe` が false)、目録の無い曲は PipeInput にすること。
#[tokio::test]
async fn niconico_hls_not_pipe() {
	let (_server, index) = hls_index().await;
	let key = sc_key(NICO_TRACK);
	assert_eq!(key.kind(), TrackKind::Niconico, "試験の前提");
	let with_index = nico_stream(&key, Some(index));
	assert!(!with_index.uses_pipe());
	let without_index = nico_stream(&key, None);
	assert!(without_index.uses_pipe());

	let env = Env::new();
	env.resolver.set_result(&key, Ok(with_index));
	env.play(NICO_TRACK);
	wait_until("再生", || started(&env.audio, &key)).await;
	env.barrier().await;
	let played = plays(&env.audio);
	assert_eq!(played.len(), 1);
	assert!(!played[0].use_pipe, "目録を持つ曲は PipeInput にしない");

	let env = Env::new();
	env.resolver.set_result(&key, Ok(without_index));
	env.play(NICO_TRACK);
	wait_until("再生", || started(&env.audio, &key)).await;
	env.barrier().await;
	let played = plays(&env.audio);
	assert_eq!(played.len(), 1);
	assert!(played[0].use_pipe, "目録の無い HLS の曲は PipeInput にする");
}

/// PipeInput で流すニコニコ動画の曲の取り直しは、目録を作らない取り直し (`refresh_without_index`) を使うこと。
///
/// - 2 回目の失敗の後の PipeInput の段と、その後の回復の再接続の両方
#[tokio::test]
async fn niconico_refresh_without_index_on_pipe() {
	let env = Env::new();
	let (_server, index) = hls_index().await;
	let a = sc_key(NICO_TRACK);
	env.resolver
		.set_result(&a, Ok(nico_stream(&a, Some(index))));

	env.play(NICO_TRACK);
	wait_until("再生", || started(&env.audio, &a)).await;
	env.barrier().await;
	fail_track(&env, &a).await;
	wait_until("1 回目の再開", || plays(&env.audio).len() == 2).await;
	env.barrier().await;
	assert!(!plays(&env.audio)[1].use_pipe);
	fail_track(&env, &a).await;
	wait_until("PipeInput の段", || plays(&env.audio).len() == 3).await;
	env.barrier().await;
	let last = plays(&env.audio).pop().unwrap();
	assert_eq!(last.key, a, "PipeInput には識別子の URL を渡す");
	assert!(last.use_pipe);
	assert!(env.has_notice("play.pipe_fallback"));

	env.audio
		.emit(AudioEvent::Disconnected {
			reason: DisconnectKind::Lost,
		})
		.await;
	wait_until("回復の再接続", || {
		connects(&env.audio) == 2 && plays(&env.audio).len() == 4
	})
	.await;
	env.barrier().await;

	let format = Some(NICO_FORMAT_ID.to_string());
	assert_eq!(
		env.resolver.refresh_calls(),
		vec![(a.clone(), format.clone())],
		"1 回目の再開は目録を作る取り直し"
	);
	assert_eq!(
		env.resolver.refresh_without_index_calls(),
		vec![(a.clone(), format.clone()), (a.clone(), format)],
		"PipeInput の段と回復の取り直しは目録を作らない"
	);
	assert!(plays(&env.audio)[3].use_pipe, "回復の後も PipeInput で流す");
}

/// 準備済みの曲を始められなければ、その曲をバックエンドから捨て、先読みで解決したストリームで
/// 同じ曲を作り直して再生すること (曲は飛ばさない)。
#[tokio::test]
async fn preloaded_start_failure_replays_the_track() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_playlist(&[&a, &b]);

	env.play(PLAYLIST_URL);
	wait_until("次の曲の準備", || !preloads(&env.audio).is_empty()).await;
	env.barrier().await;
	let track_b = track_for(&env.audio, &b).unwrap();
	env.audio.fail_next(
		AudioOp::StartPreloaded,
		AudioError::Failed("test".to_string()),
	);

	end_track(&env, &a).await;
	wait_until("2 曲目の通知", || {
		env.count_notice("play.now_playing") == 2
	})
	.await;
	env.barrier().await;

	// 始められなかった準備済みの曲を捨ててから、作り直す
	let calls = env.audio.calls();
	let index_of = |call: &AudioCall| calls.iter().position(|c| c == call);
	let start = index_of(&AudioCall::StartPreloaded(track_b)).unwrap();
	let dropped = index_of(&AudioCall::DropPreloaded(track_b)).unwrap();
	let replayed = index_of(&AudioCall::Play(expected_request(&env, &b))).unwrap();
	assert!(start < dropped && dropped < replayed, "{calls:?}");
	assert_eq!(
		plays(&env.audio),
		vec![expected_request(&env, &a), expected_request(&env, &b)]
	);
	assert_eq!(env.resolver.resolve_count(&b), 1, "解決し直さない");
	assert!(!env.has_notice("error.track_skipped"));
	assert_eq!(
		env.notice_args("play.now_playing"),
		Some(vec![("title", title(&b))])
	);
	assert_eq!(env.playback()[0].item.key, b);
}
