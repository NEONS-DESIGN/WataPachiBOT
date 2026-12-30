//! 再生の入力の組み立て。
//! - 曲の種類と解決結果から、チャンク入力・断片の入力・PipeInput のどれで流すかを決めて作る
//! - セッションの状態には触れない
//!
//! 呼び出し方:
//! ```ignore
//! let built = inputs.build(&request)?;
//! ```

use std::sync::Arc;

use arc_swap::ArcSwap;
use reqwest::Url;
use songbird::input::Input;

use crate::audio::backend::{AudioError, PlayRequest};
use crate::audio::chunked::{ChunkCancel, ChunkConfig, ChunkFailure, ChunkedRequest, UrlRefresher};
use crate::audio::first_chunk::{FirstChunk, FirstChunks};
use crate::audio::hls::{HlsIndex, HlsRefreshConfig, HlsRequest};
use crate::audio::pipe::{PipeCancel, PipeInput, PipeSpec};
use crate::audio::ranged::{RangeBackend, RangeRequest};
use crate::audio::watch::ReadActivity;
use crate::db::now_secs;
use crate::domain::{ResolvedStream, TrackKey, TrackKind};
use crate::net::guard::GuardedClient;
use crate::platform::job::Job;

/// `watch_url` の中で動画 ID に置き換える部分。
const VIDEO_ID_PLACEHOLDER: &str = "{id}";
/// 添付と直リンクの曲に PipeInput を求められたときの `AudioError::Failed` の文言。
const MSG_NO_PIPE_FOR_DIRECT: &str = "添付と音声ファイルの URL は PipeInput で再生しません";
/// 添付と直リンクの曲の URL が URL として読めないときの文言。
const MSG_INVALID_STREAM_URL: &str = "音声ファイルの URL を読めません";
/// 添付と直リンクの曲の URL が守りの確認を通らないときの文言 (URL は入れない)。
const MSG_BLOCKED_STREAM_URL: &str = "音声ファイルの URL へは接続しません";

/// 入力の取得の取り消しの口。
#[derive(Clone)]
pub enum InputCancel {
	/// `ChunkedRequest` の取得の取り消し
	Chunk(ChunkCancel),
	/// PipeInput の子のプロセスツリーの終了
	Pipe(PipeCancel),
}

impl InputCancel {
	/// 取得を取り消す。2 回目以降は何もしない。
	///
	/// # 呼び出し例
	/// `built.cancel.cancel();`
	pub fn cancel(&self) {
		match self {
			Self::Chunk(cancel) => cancel.cancel(),
			Self::Pipe(cancel) => cancel.cancel(),
		}
	}

	/// 取り消したか。
	///
	/// # 呼び出し例
	/// `assert!(built.cancel.is_cancelled());`
	pub fn is_cancelled(&self) -> bool {
		match self {
			Self::Chunk(cancel) => cancel.is_cancelled(),
			Self::Pipe(cancel) => cancel.is_cancelled(),
		}
	}
}

/// `InputFactory::build` が作った入力と、その付属物。
pub struct BuiltInput {
	/// Songbird の入力
	pub input: Input,
	/// 入力の失敗の記録。曲の終わりに見て `TrackEnded` か `TrackFailed` かを決める
	pub failure: ChunkFailure,
	/// 取得の取り消しの口
	pub cancel: InputCancel,
	/// ミキサーの読み取りの見張り
	pub activity: ReadActivity,
}

impl<B: RangeBackend> From<RangeRequest<B>> for BuiltInput {
	/// 範囲で取る入力から、失敗の記録・取り消しの口・読み取りの見張りを控えて Songbird の入力にする。
	///
	/// # 例
	/// `let built = BuiltInput::from(chunked);`
	fn from(request: RangeRequest<B>) -> Self {
		let failure = request.failure();
		let cancel = InputCancel::Chunk(request.cancel_handle());
		let activity = request.read_activity();
		Self {
			input: Input::from(request),
			failure,
			cancel,
			activity,
		}
	}
}

/// 再生の入力を作る。`SongbirdBackend` が全セッションで共有する。
///
/// 呼び出し方:
/// ```ignore
/// let built = inputs.build(&request)?;
/// ```
pub struct InputFactory {
	/// YouTube と Bandcamp の取得に使う Client
	pub client: reqwest::Client,
	/// 添付と直リンクの取得に使う、LAN などのアドレスを断る Client
	pub guarded_client: GuardedClient,
	/// SoundCloud とニコニコ動画の一覧・鍵・断片の取得に使う、転送をたどらない Client
	pub hls_client: reqwest::Client,
	pub refresher: Arc<dyn UrlRefresher>,
	pub chunk: ChunkConfig,
	/// SoundCloud の一覧の取り直しの設定 (`[soundcloud]` の許可のホストと断片の数の上限、上限時間。暗号化は断る)
	pub hls_soundcloud: HlsRefreshConfig,
	/// ニコニコ動画の一覧の取り直しの設定 (`[niconico]` の許可のホストと断片の数の上限、上限時間。AES-128 を受け付ける)
	pub hls_niconico: HlsRefreshConfig,
	/// PipeInput の起動方法。更新で環境が替わると入れ替わるため、`build` のたびに読む
	pub pipe: Arc<ArcSwap<PipeSpec>>,
	pub job: Arc<Job>,
	/// PipeInput に渡す URL の雛形 (ui.watch_url)。`{id}` を動画 ID に置き換える
	pub watch_url: String,
}

impl InputFactory {
	/// 要求から Songbird の入力を作る。
	///
	/// - `use_pipe` なら `PipeInput` を起動する。起動の方法と URL は `pipe_target` で決める。
	///   子の起動を伴う同期の処理のため、非同期の文脈からは `spawn_blocking` の中で呼ぶ
	/// - 解決結果が断片の目録 (`hls`) を持てば、`HlsRequest` を転送をたどらない Client (`hls_client`) で作る。
	///   取り直しの設定は曲の種類で選ぶ (ニコニコ動画は `hls_niconico`、それ以外は `hls_soundcloud`)。
	///   音声の層からは `ChunkedRequest` と同じに見える (取り消しは `InputCancel::Chunk`)
	/// - そうでなければ `request.stream` から `ChunkedRequest` を作る。通信は最初の読み取りまで行わない
	/// - 添付と直リンクの曲は PipeInput にしない。`ChunkedRequest` は、URL を `GuardedClient::check` で
	///   確かめてから守りの Client で作る (IP の直書きの LAN のアドレスは名前の解決を通らないため)
	///
	/// # 引数
	/// - `request`: 再生の要求
	///
	/// # 戻り値
	/// 入力、失敗の記録 (曲の終わりに見る)、取り消しの口、読み取りの見張り
	///
	/// # エラー
	/// `AudioError::Failed`: `use_pipe` でなく `stream` が無い、`PipeInput` の起動に失敗した、
	/// 添付と直リンクの曲に `use_pipe` を求められた、その URL が読めないか確認を通らない。
	/// 確認を通らないときは要求を送らない
	///
	/// # 例
	/// `let built = inputs.build(&request)?;`
	pub fn build(&self, request: &PlayRequest) -> Result<BuiltInput, AudioError> {
		self.build_warmed(request, None)
	}

	/// 要求から Songbird の入力を作る。接続の待ちの間に取り始めた最初のチャンクがあれば使う。
	///
	/// - 入力の作り方は `build` と同じ
	/// - `first_chunks` が与えられ、YouTube などの `ChunkedRequest` で流す曲 (添付と直リンク・断片の目録・PipeInput を除く) なら、
	///   曲と URL に合う預けを取り出して入力に渡す (`ChunkedRequest::with_first_chunk`)。
	///   入力の最初の取得は、範囲が合えば要求の代わりにその結果を使う
	///
	/// # 引数
	/// - `request`: 再生の要求
	/// - `first_chunks`: 最初のチャンクの預かり。None なら使わない
	///
	/// # 戻り値
	/// 入力、失敗の記録、取り消しの口、読み取りの見張り
	///
	/// # エラー
	/// `build` と同じ
	///
	/// # 例
	/// `let built = inputs.build_warmed(&request, Some(&first_chunks))?;`
	pub fn build_warmed(
		&self,
		request: &PlayRequest,
		first_chunks: Option<&FirstChunks>,
	) -> Result<BuiltInput, AudioError> {
		let guarded = request.key.kind().is_user_file();
		if request.use_pipe {
			if guarded {
				return Err(AudioError::Failed(MSG_NO_PIPE_FOR_DIRECT.to_owned()));
			}
			let (spec, url) = self.pipe_target(&request.key);
			let pipe = PipeInput::spawn(&spec, &url, &self.job)?;
			let failure = pipe.failure();
			let cancel = InputCancel::Pipe(pipe.cancel_handle());
			let activity = pipe.read_activity();
			return Ok(BuiltInput {
				input: pipe.into_input(),
				failure,
				cancel,
				activity,
			});
		}
		let Some(stream) = request.stream.clone() else {
			return Err(AudioError::Failed(format!(
				"解決結果が無いため再生できません: {}",
				request.key.log_label()
			)));
		};
		// 添付と直リンクの曲は目録を持たない (SoundCloud とニコニコ動画の解決だけが作る)。持っていても守りの道を通す
		if let (false, Some(index)) = (guarded, stream.hls.clone()) {
			let hls = self.hls_config_for(request.key.kind()).clone();
			return Ok(self.build_hls(stream, index, hls));
		}
		let (client, first) = if guarded {
			(self.checked_client(&stream.url)?, None)
		} else {
			let first = first_chunks.and_then(|chunks| chunks.take(&stream.key, &stream.url));
			(self.client.clone(), first)
		};
		let chunked = ChunkedRequest::new(
			client,
			stream,
			Arc::clone(&self.refresher),
			self.chunk.clone(),
		)
		.with_first_chunk(first);
		Ok(BuiltInput::from(chunked))
	}

	/// PipeInput の起動の方法と、yt-dlp に渡す URL を決める。
	///
	/// - URL は、YouTube は `watch_url` の `{id}` を動画 ID にしたもの、それ以外 (SoundCloud・Bandcamp・
	///   ニコニコ動画) は識別子の URL そのもの (SoundCloud はページの形も番号の形も yt-dlp が扱う)
	/// - SoundCloud の曲は Cookie の指定 (`PipeSpec::cookie_args`) を外す (ブラウザのログインの Cookie を使わない)。
	///   YouTube・Bandcamp・ニコニコ動画は設定のまま付ける
	/// - 起動の方法は更新で入れ替わるため、呼ぶたびに今のものを読む
	///
	/// # 引数
	/// - `key`: 曲の識別子 (添付と直リンクは PipeInput にしないため、呼び出し側で除く)
	///
	/// # 戻り値
	/// 起動の方法と URL
	///
	/// # 例
	/// ```ignore
	/// let (spec, url) = inputs.pipe_target(&request.key);
	/// let pipe = PipeInput::spawn(&spec, &url, &job)?;
	/// ```
	pub fn pipe_target(&self, key: &TrackKey) -> (PipeSpec, String) {
		let kind = key.kind();
		let url = match kind {
			TrackKind::YouTube => self.watch_url.replace(VIDEO_ID_PLACEHOLDER, &key.0),
			_ => key.0.clone(),
		};
		let spec = self.pipe.load();
		let spec = if kind == TrackKind::SoundCloud {
			spec.without_cookies()
		} else {
			PipeSpec::clone(&spec)
		};
		(spec, url)
	}

	/// 曲の種類に合う一覧の取り直しの設定を返す。
	///
	/// - ニコニコ動画は `hls_niconico`、それ以外 (目録を作るのは SoundCloud だけ) は `hls_soundcloud`
	///
	/// # 引数
	/// - `kind`: 曲の種類
	///
	/// # 戻り値
	/// 取り直しの設定
	///
	/// # 例
	/// `let hls = self.hls_config_for(request.key.kind()).clone();`
	fn hls_config_for(&self, kind: TrackKind) -> &HlsRefreshConfig {
		match kind {
			TrackKind::Niconico => &self.hls_niconico,
			_ => &self.hls_soundcloud,
		}
	}

	/// YouTube の解決結果の最初のチャンク (`[0, 読み手が待つ取得の大きさ)`) を取り始め、`first_chunks` に預ける。待たずに返る。
	///
	/// - 接続の完了を待つ間に最初の取得 (TLS の接続の確立を含む) を済ませ、接続の後の最初の音を早めるためのもの
	/// - `ChunkedRequest` と同じ Client (`client`) と設定 (`chunk`) で取る。取得の確かめも入力の要求と同じ
	///   (`FirstChunk::spawn`)。再生の入力は `build_warmed` で預けを受け取る
	/// - 対象は YouTube の、`ChunkedRequest` で流す曲だけ (断片の目録・ライブ配信・https 以外は除く)。
	///   `available_at` がまだ先の URL は 403 を返すため取らない
	/// - 使われなかった預けは `first_chunks` の期限で捨てられ、取得も止まる
	/// - 同じ曲と URL の預けがあれば取り直さない (温めが重なっても、取り始めた取得を捨てないため)
	/// - tokio のランタイムの中で呼ぶ
	///
	/// # 引数
	/// - `stream`: すぐ再生する曲の解決結果
	/// - `first_chunks`: 預け先 (音声のバックエンドが 1 つ持つ)
	///
	/// # 例
	/// `inputs.warm_up(&stream, &first_chunks);`
	pub fn warm_up(&self, stream: &ResolvedStream, first_chunks: &Arc<FirstChunks>) {
		let chunked =
			stream.key.kind() == TrackKind::YouTube && !stream.uses_pipe() && stream.hls.is_none();
		let available = stream
			.available_at
			.is_none_or(|available_at| available_at <= now_secs());
		if !chunked || !available || first_chunks.contains(&stream.key, &stream.url) {
			return;
		}
		if let Some(chunk) = FirstChunk::spawn(&self.client, stream, &self.chunk) {
			first_chunks.store(stream.key.clone(), stream.url.clone(), chunk);
		}
	}

	/// 断片の目録から `HlsRequest` の入力を作る。通信は最初の中身の読み取りまで行わない。
	///
	/// - 取得は転送をたどらない `hls_client` で行う (許可の外のホストへ要求を送らないため)
	/// - 取り直しは `refresher` と、曲の種類で選んだ設定 (`hls`) で行う
	///
	/// # 引数
	/// - `stream`: 解決結果 (取り直しに識別子と形式を使う)
	/// - `index`: 解決結果の断片の目録
	/// - `hls`: 曲の種類に合う一覧の取り直しの設定 (`hls_config_for`)
	///
	/// # 戻り値
	/// 入力、失敗の記録、取り消しの口 (`InputCancel::Chunk`)、読み取りの見張り
	///
	/// # 例
	/// `return Ok(self.build_hls(stream, index, hls));`
	fn build_hls(
		&self,
		stream: ResolvedStream,
		index: Arc<HlsIndex>,
		hls: HlsRefreshConfig,
	) -> BuiltInput {
		BuiltInput::from(HlsRequest::new(
			self.hls_client.clone(),
			stream,
			index,
			Arc::clone(&self.refresher),
			self.chunk.clone(),
			hls,
		))
	}

	/// 添付と直リンクの URL を確かめ、取得に使う守りの Client を返す。
	///
	/// - 断ったときはホストと確かめの誤り (断ったアドレスを含む) だけを WARN に出す。
	///   URL の全体は署名を含みうるため、ログにもエラーの文言にも出さない
	///
	/// # 引数
	/// - `url`: 解決結果の URL
	///
	/// # 戻り値
	/// 確かめを通った URL の取得に使う Client
	///
	/// # エラー
	/// `AudioError::Failed`: URL が読めない、または `GuardedClient::check` を通らない
	///
	/// # 例
	/// `let client = self.checked_client(&stream.url)?;`
	fn checked_client(&self, url: &str) -> Result<reqwest::Client, AudioError> {
		let parsed =
			Url::parse(url).map_err(|_| AudioError::Failed(MSG_INVALID_STREAM_URL.to_owned()))?;
		if let Err(error) = self.guarded_client.check(&parsed) {
			tracing::warn!(
				host = parsed.host_str().unwrap_or(""),
				%error,
				"音声ファイルの URL を確かめた結果、取得を断りました"
			);
			return Err(AudioError::Failed(MSG_BLOCKED_STREAM_URL.to_owned()));
		}
		Ok(self.guarded_client.prechecked_client())
	}
}
