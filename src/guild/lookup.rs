//! GuildActor の `?p` の受け付けと問い合わせ、キューへの追加。
//! - `actor.rs` の子のモジュール。アクターの状態を直接扱う
//! - 問い合わせ (解決、検索、一覧) は別タスクで行い、結果を `QueryResolved` で受け取る
//! - 呼び出し: `self.on_play(&query, context).await`

use std::sync::Arc;
use std::time::Duration;

use super::tasks::TaskKind;
use super::GuildActor;
use crate::db::queue::{AppendResult, NewQueueItem};
use crate::db::{cache, DbError};
use crate::domain::{
	AttachmentRef, ChannelId, GuildId, Priority, ResolveError, ResolveErrorCode, ResolvedStream,
	TrackKey, UserId,
};
use crate::gateway::attachments::HistoryAccess;
use crate::guild::message::{CommandContext, GuildMessage, LookupKind, QueryResult};
use crate::guild::notices::{
	counted, keys, lookup_failure_key, plain, titled, with_args, QueuedNotice,
};
use crate::guild::notifier::{Card, Notice, PlaylistCard, TrackCard};
use crate::guild::query::{self, Query};
use crate::guild::store::{self, item_from_meta, item_from_stream};
use crate::ui::embed::track_url;

/// 問い合わせの結果を、キューへ入れる形に直したもの。
struct Found {
	/// キューへ入れる曲 (並びの順)
	items: Vec<NewQueueItem>,
	/// 先読みの状態へ預ける解決結果 (動画 URL、最初の添付)
	stash: Option<ResolvedStream>,
	/// 追加の通知に要る値。曲が 1 つも無ければ None
	summary: Option<FoundSummary>,
}

/// 追加の通知に要る、見つかった曲の値。
struct FoundSummary {
	/// 最初の曲
	first: NewQueueItem,
	/// 1 曲だけのカードの画像。解決で分かった曲 (動画 URL、添付) だけが持つ
	thumbnail: Option<String>,
	/// 1 曲だけのカードのリンクに使う曲のページ (SoundCloud の番号の形の曲だけが使う)
	webpage_url: Option<String>,
	/// プレイリストとして知らせるなら、その値
	playlist: Option<FoundPlaylist>,
}

/// プレイリストのカードに出す値。
struct FoundPlaylist {
	url: String,
	title: Option<String>,
	/// 途中までになった一覧の読めた曲数
	partial: Option<u32>,
}

/// キューへ入れた結果。
struct Added {
	result: AppendResult,
	/// 足した最初の曲をすぐ再生するか (再生の開始を知らせるため、1 曲の追加は知らせない)
	starts_now: bool,
}

impl Found {
	/// 問い合わせの結果を直す。
	///
	/// - 添付は 2 つ以上ならプレイリストとして扱う (名前は最初の添付の題名、URL は元のメッセージへのリンク)
	///
	/// # 引数
	/// - `found`: 問い合わせの結果
	/// - `user`: 依頼者
	/// - `link`: 曲の識別子からリンク先を作る処理 (添付のメッセージへのリンクに使う)
	///
	/// # 戻り値
	/// キューへ入れる曲と、通知に要る値
	///
	/// # 呼び出し例
	/// ```ignore
	/// let found = Found::new(result, user, |key| track_url(ui, guild, key));
	/// ```
	fn new(found: QueryResult, user: UserId, link: impl Fn(&TrackKey) -> String) -> Self {
		let (items, stash, playlist): (Vec<NewQueueItem>, _, _) = match found {
			QueryResult::Video(stream) => {
				(vec![item_from_stream(&stream, user)], Some(stream), None)
			}
			QueryResult::Search(meta) => (vec![item_from_meta(meta, user)], None, None),
			QueryResult::Playlist { url, meta: list } => {
				let read = u32::try_from(list.entries.len()).unwrap_or(u32::MAX);
				let playlist = FoundPlaylist {
					url,
					title: list.title,
					partial: list.truncated.then_some(read),
				};
				let items = list
					.entries
					.into_iter()
					.map(|meta| item_from_meta(meta, user))
					.collect();
				(items, None, Some(playlist))
			}
			QueryResult::Attachments(streams) => {
				let items = streams
					.iter()
					.map(|stream| item_from_stream(stream, user))
					.collect();
				let playlist =
					streams
						.first()
						.filter(|_| streams.len() > 1)
						.map(|stream| FoundPlaylist {
							url: link(&stream.key),
							title: Some(stream.title.clone()),
							partial: None,
						});
				(items, streams.into_iter().next(), playlist)
			}
		};
		let summary = items.first().cloned().map(|first| FoundSummary {
			first,
			thumbnail: stash.as_ref().and_then(|stream| stream.thumbnail.clone()),
			webpage_url: stash.as_ref().and_then(|stream| stream.webpage_url.clone()),
			playlist,
		});
		Self {
			items,
			stash,
			summary,
		}
	}
}

impl FoundSummary {
	/// 追加の通知を作る。
	///
	/// # 引数
	/// - `guild`: 対象のギルド
	/// - `added`: キューへ入れた結果 (1 曲以上入れたもの)
	///
	/// # 戻り値
	/// プレイリストなら追加数と断った数、1 曲なら追加の通知。すぐ再生する 1 曲なら None
	///
	/// # 呼び出し例
	/// ```ignore
	/// if let Some(notice) = summary.into_notice(guild, &added) { self.notify(channel, notice); }
	/// ```
	fn into_notice(self, guild: GuildId, added: &Added) -> Option<Notice> {
		let first = self.first;
		if let Some(playlist) = self.playlist {
			return Some(counted(PlaylistCard {
				guild,
				title: playlist.title,
				url: playlist.url,
				first_key: Some(first.key),
				added: added.result.added,
				rejected: added.result.rejected,
				partial: playlist.partial,
				requester: first.requester_id,
			}));
		}
		if added.starts_now {
			return None;
		}
		let mut notice = titled(keys::QUEUED, &first.title);
		notice.card = Some(Card::Queued(TrackCard {
			guild,
			key: first.key,
			title: first.title,
			duration_s: first.duration_s,
			thumbnail: self.thumbnail,
			webpage_url: self.webpage_url,
			requester: first.requester_id,
			waiting: added.result.before + added.result.added,
		}));
		Some(notice)
	}
}

impl GuildActor {
	/// `?p` を受ける。
	///
	/// - 実行者がボイスチャンネルに居なければ、エラーを通知して終える
	/// - 対応外の URL、空の検索語 (`<>` だけなど) は、問い合わせず、接続も始めずにエラーを通知する
	/// - Idle なら準備中を通知して接続を始める。問い合わせ (解決、検索、一覧) は常に別タスクで行う
	///
	/// # 引数
	/// - `text`: `?p` の引数
	/// - `context`: コマンドの発行元
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_play(&query, context).await;
	/// ```
	pub(super) async fn on_play(&mut self, text: &str, context: CommandContext) {
		let Some(voice) = self.invoker_voice(&context) else {
			return;
		};
		let query = query::classify(text);
		let rejected = match query {
			Query::Unsupported => Some(keys::UNSUPPORTED_URL),
			Query::SoundCloudUnsupported => Some(keys::SOUNDCLOUD_UNSUPPORTED_URL),
			Query::NiconicoUnsupported => Some(keys::NICONICO_UNSUPPORTED_URL),
			Query::Empty => Some(keys::LOOKUP_SEARCH_EMPTY),
			Query::Track(_)
			| Query::Playlist(_)
			| Query::Search(_)
			| Query::SoundCloudShortLink(_) => None,
		};
		if let Some(key) = rejected {
			self.notify(context.text_channel, plain(key));
			return;
		}
		self.begin_session_if_needed(voice, context.text_channel)
			.await;
		// 問い合わせを先に始め、通知先の書き込みを待つ間も解決を進める (結果の通知先は context が持つ)
		let text = context.text_channel;
		self.spawn_lookup(query, context).await;
		self.follow_text_channel(text).await;
	}

	/// `?p` の実行者が入っているボイスチャンネルを返す。入っていなければ `error.not_in_voice` を通知する。
	///
	/// # 引数
	/// - `context`: コマンドの発行元
	///
	/// # 戻り値
	/// 実行者のボイスチャンネル。入っていなければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// let Some(voice) = self.invoker_voice(&context) else { return; };
	/// ```
	fn invoker_voice(&mut self, context: &CommandContext) -> Option<ChannelId> {
		if context.voice_channel.is_none() {
			self.notify(context.text_channel, plain(keys::NOT_IN_VOICE));
		}
		context.voice_channel
	}

	/// 引数なしの `?p` の音声の添付を受ける。
	///
	/// - 実行者がボイスチャンネルに居なければ、エラーを通知して終える
	/// - `direct.enabled` が false なら `error.direct_disabled` を通知し、接続もキューも DB も変えない
	/// - Idle なら準備中を通知して接続を始める
	/// - 各添付の解決結果を解決のキャッシュ (`resolve_cache`、`track_meta`) に書き、書き込みを待つ。
	///   書けなければ `error.lookup_failed` を通知し、何もキューへ入れない
	/// - 書けたら `?p` の問い合わせの結果と同じ道筋でキューへ入れ、次の曲か先読みを始める。ワーカーは使わない
	/// - 1 曲以上入れたら、添付のチャンネルを Bot が読み直せるかを別タスクで確かめる (`spawn_history_check`)
	///
	/// # 引数
	/// - `attachments`: そのメッセージの音声の添付 (添付の順)
	/// - `context`: コマンドの発行元
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_play_attachments(attachments, context).await;
	/// ```
	pub(super) async fn on_play_attachments(
		&mut self,
		attachments: Vec<AttachmentRef>,
		context: CommandContext,
	) {
		let Some(voice) = self.invoker_voice(&context) else {
			return;
		};
		if !self.deps.config.direct.enabled {
			self.notify(context.text_channel, plain(keys::DIRECT_DISABLED));
			return;
		}
		// 解析器は空の一覧を作らないが、念のため接続を始める前に断る
		let Some(source_channel) = attachments.first().map(|attachment| attachment.channel) else {
			self.notify(context.text_channel, plain(keys::LOOKUP_FAILED));
			return;
		};
		self.begin_session_if_needed(voice, context.text_channel)
			.await;
		self.follow_text_channel(context.text_channel).await;
		let streams: Vec<ResolvedStream> =
			attachments.iter().map(AttachmentRef::to_stream).collect();
		let rows = streams.clone();
		let written = self
			.write(move |c| {
				for stream in &rows {
					cache::put_stream(c, stream)?;
				}
				Ok(())
			})
			.await;
		let added = match written {
			Ok(()) => {
				self.enqueue_found(QueryResult::Attachments(streams), &context)
					.await
			}
			Err(error) => {
				tracing::error!(guild = self.guild.get(), %error, "添付の解決結果を書けません");
				self.notify_lookup(context.text_channel, plain(keys::LOOKUP_FAILED));
				0
			}
		};
		self.continue_after_lookup().await;
		if added > 0 {
			self.spawn_history_check(source_channel, context.text_channel);
		}
	}

	/// 添付のチャンネルを Bot が読み直せるかを別タスクで確かめ、権限が無いと確かめたら `play.attachment_no_history` を送る。
	///
	/// - 読み直せないと、URL の期限 (約 24 時間) の後に添付の曲を取り直せない旨を知らせる
	/// - 確かめるのは `direct.discord_fetch_timeout_secs` まで
	/// - 確かめられない (`Unknown`、時間切れ) ときは知らせない。権限が無いと決めつけて誤った案内をしないため
	/// - 通知は通知のタスクへ直接渡す。この関数より前に渡した追加の知らせの後に届く
	///
	/// # 引数
	/// - `channel`: 添付のあるチャンネル
	/// - `reply`: 通知先のテキストチャンネル
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_history_check(attachment.channel, context.text_channel);
	/// ```
	fn spawn_history_check(&self, channel: ChannelId, reply: ChannelId) {
		let source = Arc::clone(&self.deps.attachments);
		let notices = self.notices.clone();
		let guild = self.guild;
		let limit = Duration::from_secs(self.deps.config.direct.discord_fetch_timeout_secs);
		tokio::spawn(async move {
			let access = tokio::time::timeout(limit, source.history_access(channel))
				.await
				.unwrap_or(HistoryAccess::Unknown);
			match access {
				HistoryAccess::Denied => {}
				HistoryAccess::Allowed => return,
				HistoryAccess::Unknown => {
					tracing::debug!(
						guild = guild.get(),
						channel = channel.get(),
						"履歴の権限を確かめられないため、権限の知らせを出しません"
					);
					return;
				}
			}
			let queued = QueuedNotice {
				channel: reply,
				notice: plain(keys::ATTACHMENT_NO_HISTORY),
				replaces_preparing: false,
			};
			if notices.send(queued).is_err() {
				tracing::debug!(
					guild = guild.get(),
					"通知のタスクが終了しているため、権限の知らせを捨てます"
				);
			}
		});
	}

	/// `?p` の問い合わせを別タスクで始める。結果は `QueryResolved` で届く。
	///
	/// - 動画は解決 (`Priority::Interactive`)、検索語は検索、プレイリストは一覧の取得
	///   (上限はギルドの `playlist_limit`)
	/// - SoundCloud の短縮リンクは、まず行き先を問い合わせ (`expand_short_link`)、曲なら解決、プレイリストなら
	///   一覧の取得へ進む。結果の種類 (`LookupKind`) は行き先のもの。行き先を得られなければ動画の失敗として知らせる
	///
	/// # 引数
	/// - `query`: 分類済みの引数 (`Unsupported` と `Empty` 以外)
	/// - `context`: コマンドの発行元。結果に添えて返す
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_lookup(query, context).await;
	/// ```
	async fn spawn_lookup(&mut self, query: Query, context: CommandContext) {
		// 設定の読み込み (DB) はプレイリストになりうるときだけ待つ。動画と検索の問い合わせを遅らせない。
		// 短縮リンクは行き先を問い合わせるまでプレイリストか分からないため、先に読んでおく
		let playlist_limit = match query {
			Query::Playlist(_) | Query::SoundCloudShortLink(_) => {
				self.settings().await.playlist_limit
			}
			_ => 0,
		};
		let resolver = self.deps.resolver.clone();
		let task_context = context.clone();
		let session = self.session;
		self.pending_lookups += 1;
		// 処理が異常終了したときの失敗の種類。短縮リンクは行き先が分からないため動画として扱う
		let task_kind = TaskKind::Lookup {
			session,
			context,
			kind: lookup_kind(&query),
		};
		self.spawn_task(task_kind, async move {
			let query = match query {
				Query::SoundCloudShortLink(url) => match resolver.expand_short_link(&url).await {
					Ok(expanded) => expanded,
					Err(error) => {
						return GuildMessage::QueryResolved {
							session,
							context: task_context,
							kind: LookupKind::Video,
							result: Err(error),
						};
					}
				},
				other => other,
			};
			let kind = lookup_kind(&query);
			let result = match query {
				Query::Track(id) => resolver
					.resolve(&id, Priority::Interactive)
					.await
					.map(QueryResult::Video),
				Query::Search(text) => resolver
					.search(&text, Priority::Interactive)
					.await
					.map(QueryResult::Search),
				Query::Playlist(url) => resolver
					.flat_playlist(&url, playlist_limit)
					.await
					.map(|meta| QueryResult::Playlist { url, meta }),
				// 短縮リンクの行き先が再び短縮リンクになることは無い (`expand_short_link` は曲かプレイリストだけを返す)
				Query::Unsupported
				| Query::SoundCloudUnsupported
				| Query::NiconicoUnsupported
				| Query::SoundCloudShortLink(_)
				| Query::Empty => Err(ResolveError::Worker {
					code: ResolveErrorCode::UnsupportedUrl,
					message: String::new(),
				}),
			};
			GuildMessage::QueryResolved {
				session,
				context: task_context,
				kind,
				result,
			}
		});
	}

	/// `?p` の問い合わせの結果を受ける。
	///
	/// - 前のセッション (接続の失敗や退出の前) の結果なら捨てる。待ちの数も減らさない
	///   (待ちの数はセッションの終わりで 0 に戻してあり、今のセッションの問い合わせだけを数える)
	/// - 成功ならキューへ入れ、今の曲が無ければ次の曲を始める。失敗なら通知する
	///   (YouTube の利用制限とプールの一時停止は専用の文言。自動では取り直さない)
	///
	/// # 引数
	/// - `session`: 問い合わせを起動したときのセッションの番号
	/// - `context`: コマンドの発行元
	/// - `result`: 問い合わせの結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_query_resolved(session, context, kind, result).await;
	/// ```
	pub(super) async fn on_query_resolved(
		&mut self,
		session: u64,
		context: CommandContext,
		kind: LookupKind,
		result: Result<QueryResult, ResolveError>,
	) {
		if !self.is_current_session(session) {
			tracing::debug!(
				guild = self.guild.get(),
				session,
				"前のセッションの ?p の結果を捨てます"
			);
			return;
		}
		self.pending_lookups = self.pending_lookups.saturating_sub(1);
		match result {
			Ok(found) => {
				self.enqueue_found(found, &context).await;
			}
			Err(error) => {
				tracing::warn!(guild = self.guild.get(), %error, "?p の問い合わせに失敗しました");
				self.notify_lookup(
					context.text_channel,
					plain(lookup_failure_key(&error, kind)),
				);
			}
		}
		self.continue_after_lookup().await;
	}

	/// `?p` の結果をキューへ入れた後 (または失敗を知らせた後) に、次の曲か先読みを始める。
	///
	/// - 音声セッションがあり今の曲が無ければ次の曲を始め、それ以外は先読みを進める
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.continue_after_lookup().await;
	/// ```
	async fn continue_after_lookup(&mut self) {
		if self.voice.is_some() && self.current.is_none() {
			self.start_next().await;
		} else {
			self.kick_prefetch().await;
		}
	}

	/// 問い合わせで見つかった曲をキューの末尾へ入れ、結果を通知する。
	///
	/// - 上限 (`queue_limit`) を超える分は入れない
	/// - プレイリストは追加数と断った数を通知する。1 曲ならすぐ再生しない場合だけ追加を通知する。
	///   復元の接続を待つ間 (`pending_restore`) は、保存されていた曲を先に再生するため、すぐ再生しない扱いにする
	/// - 動画 URL の解決結果は先読みの状態へ預け、再生時に解決し直さない
	/// - 接続を待つ間 (音声セッションが無い間) は、接続の後に最初に再生する曲 (残っていたキューの先頭、
	///   無ければ足した曲) の解決を、接続の完了を待たずに始める (`spawn_early_resolve`)。
	///   すぐ再生する解決済みの曲 (動画 URL) は、最初のチャンクを先に取り始める (`AudioBackend::warm_up`)
	/// - 動画 URL がライブ配信なら、キューに入れずに `error.live_unsupported` を通知する
	/// - 添付は添付の順に入れる。1 つなら動画 URL と同じく知らせ、2 つ以上ならプレイリストと同じく知らせる
	///   (名前は最初の添付の題名、URL は元のメッセージへのリンク)。最初の添付の解決結果は先読みの状態へ預ける
	///
	/// # 引数
	/// - `found`: 問い合わせの結果
	/// - `context`: コマンドの発行元 (依頼者と通知先)
	///
	/// # 戻り値
	/// キューへ入れた曲数。入れなかったら 0
	///
	/// # 呼び出し例
	/// ```ignore
	/// let added = self.enqueue_found(found, &context).await;
	/// ```
	async fn enqueue_found(&mut self, found: QueryResult, context: &CommandContext) -> u32 {
		let user = context.user;
		// ライブ配信には対応しない (PipeInput の出力を Songbird が読めないため)。キューに入れずに断る
		if let QueryResult::Video(stream) = &found {
			if stream.is_live {
				self.notify_lookup(context.text_channel, plain(keys::LIVE_UNSUPPORTED));
				return 0;
			}
		}
		let ui = &self.deps.config.ui;
		let guild = self.guild;
		let Found {
			items,
			stash,
			summary,
		} = Found::new(found, user, |key| track_url(ui, guild, key));
		let Some(summary) = summary else {
			self.notify_lookup(context.text_channel, plain(keys::PLAYLIST_EMPTY));
			return 0;
		};
		let limit = self.settings().await.queue_limit;
		let added = match self.store_found(items, stash, limit).await {
			Ok(added) => added,
			Err(error) => {
				tracing::error!(guild = guild.get(), %error, "キューに追加できません");
				self.notify_lookup(context.text_channel, plain(keys::LOOKUP_FAILED));
				return 0;
			}
		};
		if added.result.added == 0 {
			let notice = with_args(keys::QUEUE_FULL, [(keys::ARG_LIMIT, limit.to_string())]);
			self.notify_lookup(context.text_channel, notice);
			return 0;
		}
		if let Some(notice) = summary.into_notice(guild, &added) {
			self.notify(context.text_channel, notice);
		}
		added.result.added
	}

	/// 見つかった曲をキューへ書き込み、解決結果を預け、接続を待つ間なら最初に再生する曲の解決を始める。
	///
	/// # 引数
	/// - `items`: キューへ入れる曲
	/// - `stash`: 先読みの状態へ預ける解決結果
	/// - `limit`: キューの上限
	///
	/// # 戻り値
	/// 追加の結果と、すぐ再生するか
	///
	/// # エラー
	/// 書き込みの失敗 (やり直しても失敗したとき)。何も預けず、解決も始めない
	///
	/// # 呼び出し例
	/// ```ignore
	/// let added = self.store_found(items, stash, limit).await?;
	/// ```
	async fn store_found(
		&mut self,
		items: Vec<NewQueueItem>,
		stash: Option<ResolvedStream>,
		limit: u32,
	) -> Result<Added, DbError> {
		let guild = self.guild;
		let store::Enqueued {
			appended,
			played_row,
			first,
		} = self
			.write(move |c| store::enqueue(c, guild, &items, limit))
			.await?;
		// 今の曲が無いのに playback_state に行があれば、前のセッションで戻せなかった曲。
		// 次のセッションの最初に先頭へ戻って先に鳴るため、足した曲はすぐには再生しない
		// (待機数は、その曲が今の曲になった後のキューの曲数のため数えない)
		let leftover = self.current.is_none() && played_row;
		// 復元の接続を待つ間は、接続の後に保存されていた曲を先に再生するため、すぐには再生しない
		let starts_now = self.current.is_none()
			&& appended.before == 0
			&& !leftover
			&& self.pending_restore.is_none();
		if let (Some(stream), true) = (stash, appended.added > 0) {
			// 接続を待つ間にすぐ再生する曲は、最初のチャンクを先に取り始める
			if starts_now && self.voice.is_none() {
				self.deps.audio.warm_up(&stream);
			}
			self.prefetch.stash(stream);
		}
		// 接続を待つ間は、接続の後に最初に再生する曲の解決を先に始める (最初の音を早める)。
		// 前から残っていた曲があれば、足した曲でなくその曲になる
		let resolve_early =
			self.current.is_none() && self.pending_restore.is_none() && self.voice.is_none();
		if let Some(key) = first.filter(|_| resolve_early) {
			self.spawn_early_resolve(key);
		}
		Ok(Added {
			result: appended,
			starts_now,
		})
	}

	/// `?p` の問い合わせの失敗 (キューへ入らなかった) を通知する。
	///
	/// - 今の曲が無ければ (セッションの最初の曲の準備の失敗)、準備の結果として準備中のメッセージを置き換える
	/// - 今の曲があれば (再生中や準備中に別の `?p` が失敗した)、置き換えずに新しく送る
	///
	/// # 引数
	/// - `channel`: 送り先のテキストチャンネル
	/// - `notice`: 通知
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.notify_lookup(context.text_channel, plain(keys::LOOKUP_FAILED));
	/// ```
	fn notify_lookup(&mut self, channel: ChannelId, notice: Notice) {
		self.send_notice(channel, notice, self.current.is_none());
	}
}

/// `?p` の引数の種類から、問い合わせの種類 (失敗の文言の選び方) を決める。
///
/// - 短縮リンクと、問い合わせない引数 (`Unsupported` など) は動画として扱う
///
/// # 引数
/// - `query`: 分類済みの引数
///
/// # 戻り値
/// 問い合わせの種類
///
/// # 呼び出し例
/// ```ignore
/// let kind = lookup_kind(&query);
/// ```
fn lookup_kind(query: &Query) -> LookupKind {
	match query {
		Query::Search(_) => LookupKind::Search,
		Query::Playlist(_) => LookupKind::Playlist,
		Query::Track(_)
		| Query::Unsupported
		| Query::SoundCloudUnsupported
		| Query::NiconicoUnsupported
		| Query::SoundCloudShortLink(_)
		| Query::Empty => LookupKind::Video,
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::domain::{PlaylistMeta, TrackMeta};

	fn user() -> UserId {
		UserId::new(7)
	}

	fn meta(name: &str) -> TrackMeta {
		TrackMeta {
			key: TrackKey(name.to_owned()),
			title: format!("title {name}"),
			duration_s: Some(10),
			thumbnail: None,
		}
	}

	fn playlist(names: &[&str], truncated: bool) -> QueryResult {
		QueryResult::Playlist {
			url: "https://example.com/list".to_owned(),
			meta: PlaylistMeta {
				title: Some("list".to_owned()),
				entries: names.iter().map(|name| meta(name)).collect(),
				truncated,
			},
		}
	}

	fn added(before: u32, count: u32, starts_now: bool) -> Added {
		Added {
			result: AppendResult {
				added: count,
				rejected: 0,
				before,
			},
			starts_now,
		}
	}

	fn found(result: QueryResult) -> Found {
		Found::new(result, user(), |key| format!("link:{}", key.0))
	}

	#[test]
	fn empty_playlist_has_no_summary() {
		let found = found(playlist(&[], false));
		assert!(found.items.is_empty());
		assert!(found.summary.is_none());
	}

	#[test]
	fn truncated_playlist_reports_read_count() {
		let found = found(playlist(&["a", "b"], true));
		assert_eq!(found.items.len(), 2);
		assert!(found.stash.is_none());
		let notice = found
			.summary
			.and_then(|summary| summary.into_notice(GuildId::new(1), &added(0, 2, true)))
			.expect("プレイリストの通知");
		let Some(Card::Playlist(card)) = notice.card else {
			panic!("プレイリストのカードが無い");
		};
		assert_eq!((card.partial, card.added), (Some(2), 2));
		assert_eq!(card.first_key, Some(TrackKey("a".to_owned())));
	}

	#[test]
	fn single_track_is_announced_only_when_waiting() {
		let search = || found(QueryResult::Search(meta("a"))).summary.expect("1 曲");
		let guild = GuildId::new(1);
		assert!(search().into_notice(guild, &added(0, 1, true)).is_none());
		let notice = search()
			.into_notice(guild, &added(2, 1, false))
			.expect("追加の通知");
		assert_eq!(notice.card.and_then(|card| card.waiting()), Some(3));
	}
}
