//! PipeInput。`python -m yt_dlp -o -` の標準出力を Songbird の入力にする予備の経路。
//!
//! - シークできない。先頭から再生する
//! - 子は Job に入れる。Bot が異常終了しても OS が子を終わらせる
//! - 入力が捨てられると `ChildContainer` の Drop が子を kill して回収する
//! - 子ごとの Job (Bot 全体の Job の内側) にも入れ、`PipeCancel::cancel` でそのプロセスツリーを終わらせる。
//!   ミキサーが標準出力の読み取りで止まっていても、書き手が消えて読み取りが終わり、止める命令を処理できる。
//!   venv の python.exe はランチャーで実体を子として起動するため、子 1 つではなくツリーごと終わらせる
//! - 取り消した子の読み取りのエラーと終了コードは失敗として記録しない
//! - 標準出力は読み取りの見張り (`WatchedSource`) で包む。位置の問い合わせで止まっているかを見るため
//! - 標準出力の終わり (EOF) で子の終了コードを見て、0 でなければ失敗を `ChunkFailure` に記録する。
//!   Songbird は入力の終わりと失敗を区別しないため、バックエンドが曲の終わりにこれを見て
//!   `TrackEnded` か `TrackFailed` かを決める。読み取りのエラーも同じく記録する
//! - EOF の時点で子がまだ終わっていなければ、終了の確認を別のスレッドへ渡し、読み取りはすぐに EOF を返す。
//!   ミキサーのスレッド (ほかのギルドの曲も同じスレッドで混ぜる) を待たせないため。
//!   確認が済むまで `ChunkFailure::get` が待つので、曲の終わりのイベントは終了コードを見てから決まる
//! - 子の標準出力は専用のスレッド (`pipe-stdout`) が有限のリング (`PIPE_RING_CAPACITY`) へ先に読み込み、
//!   ミキサーはリングから読む。ミキサーのスレッドが子の書き込みの遅れ (OS のパイプの小さな詰まり) で止まらないようにするため。
//!   リングが空のときだけ、読み込みのスレッドが書くのを待つ。EOF・読み取りのエラー・終了コードの扱いは読み込みのスレッドで
//!   今までどおり行い (`PipeReader`)、終わりはリングの中身を読み切った後に読み手へ渡す
//! - 読み手 (入力) が EOF の前に捨てられたら、取り消しの口で子のツリーを終わらせる (読み込みのスレッドを止めるため)
//! - 子の標準エラーは読み取りスレッドで 1 行ずつ `tracing::debug!` へ流す。URL は出さない
//! - URL は http / https だけを受け、`--` の後に渡す (オプションやローカルのファイルとして読ませない)
//! - 作業ディレクトリは子ごとの専用のディレクトリ (`PipeWorkDirs`) にする。yt-dlp が HLS の断片を
//!   作業ディレクトリへ書くため、取り消しで残った断片を Bot の実行ディレクトリに散らかさない
//!
//! 呼び出し方:
//! ```no_run
//! # use watapachi_bot::audio::pipe::{PipeInput, PipeSpec};
//! # use watapachi_bot::platform::job::Job;
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let config: watapachi_bot::config::Config = todo!();
//! let spec = PipeSpec::from_config(&config, &config.paths.worker_python);
//! let job = Job::new()?;
//! let input = PipeInput::spawn(&spec, "https://www.youtube.com/watch?v=...", &job)?;
//! let failure = input.failure(); // 曲の終わりに failure.get() を見る
//! let cancel = input.cancel_handle(); // 曲を止めるときに cancel.cancel() を呼ぶ
//! let songbird_input = input.into_input();
//! # Ok(())
//! # }
//! ```

use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Error as IoError, ErrorKind, Read, Result as IoResult};
use std::os::windows::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStderr, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use songbird::input::{AudioStream, ChildContainer, Input, LiveInput};
use symphonia::core::io::{MediaSource, ReadOnlySource};

use crate::audio::backend::AudioError;
use crate::audio::pipe_work::{PipeWorkDir, PipeWorkDirs};
use crate::audio::ranged::{ChunkError, ChunkFailure, ADAPTER_BUFFER};
use crate::audio::watch::{ReadActivity, WatchedSource};
use crate::config::Config;
use crate::platform::job::Job;
use crate::platform::priority;
use crate::platform::suspended::{self, CREATE_SUSPENDED};

/// 標準エラーの 1 行に含まれる URL の置き換え先。
const URL_PLACEHOLDER: &str = "<url>";
/// 子に渡してよい URL のスキーム。
const ALLOWED_SCHEMES: [&str; 2] = ["http", "https"];
/// ブラウザの Cookie を使わせる yt-dlp のオプション。
const COOKIES_FROM_BROWSER: &str = "--cookies-from-browser";
/// これより後の引数をオプションとして読ませない区切り。
const END_OF_OPTIONS: &str = "--";
/// 標準出力の終わりから子の終了を待つ上限。設定項目に無いため固定値にする。
/// 曲の終わりのイベントがこの確認を待つため短くする (yt-dlp は標準出力を閉じるとすぐ終わる)。
const EXIT_WAIT: Duration = Duration::from_millis(500);
/// 子の終了を確かめる間隔。設定項目に無いため固定値にする。
const EXIT_POLL: Duration = Duration::from_millis(10);
/// 子の終了を確かめるスレッドの名前。
const EXIT_WATCH_THREAD: &str = "pipe-exit";
/// 読み取りの見張りのログに添える入力の名前 (URL は署名を含みうるため出さない)。
const ACTIVITY_LABEL: &str = "PipeInput";
/// 標準出力を先に読み込んでおくリングの大きさ。チャンクの入力のアダプターと同じ (Opus 160kbps で約 13 秒)。
/// 設定項目に無いため固定値にする。
const PIPE_RING_CAPACITY: usize = ADAPTER_BUFFER;
/// 読み込みのスレッドが標準出力から 1 回に読む量の上限。設定項目に無いため固定値にする。
const PIPE_READ_BLOCK: usize = 32 * 1024;
/// 標準出力をリングへ読み込むスレッドの名前。
const STDOUT_THREAD: &str = "pipe-stdout";

/// 子の起動方法。
#[derive(Debug, Clone)]
pub struct PipeSpec {
	/// 起動する python の実行ファイル。
	pub python: PathBuf,
	/// python の後に付ける引数。本番は
	/// `["-m", "yt_dlp", "--quiet", "--no-warnings", "--no-playlist", "-f", <pipe_format>, "-o", "-"]`
	/// と User-Agent の指定。`--` と URL は `PipeInput::spawn` が最後に足す。
	pub args: Vec<String>,
	/// Cookie の指定 (`["--cookies-from-browser", <ブラウザ>]`)。使わなければ空。
	/// `args` の後に付ける。SoundCloud の曲では付けない (`without_cookies`)
	pub cookie_args: Vec<String>,
	/// 子ごとの作業ディレクトリの置き場。None なら Bot の作業ディレクトリのまま起動する (試験用)
	pub work: Option<PipeWorkDirs>,
}

impl PipeSpec {
	/// 設定から本番の起動方法を作る。
	///
	/// - 引数の `python` を python にする (起動時に選んだ環境の python.exe)
	/// - `playback.pipe_format` を `-f` に渡す
	/// - `worker.cookies_browser` が空でなければ、`cookie_args` を `--cookies-from-browser <ブラウザ>` にする
	/// - `worker.user_agent` が空でなければ `--user-agent` を付ける
	/// - 子の作業ディレクトリの置き場を `paths.pipe_work` にする (根の用意は起動時に `PipeWorkDirs::prepare` で行う)
	///
	/// # 引数
	/// - `config`: 設定
	/// - `python`: 起動する python.exe
	///
	/// # 戻り値
	/// 本番の起動方法
	///
	/// # 例
	/// `let spec = PipeSpec::from_config(&config, &python);`
	pub fn from_config(config: &Config, python: &Path) -> PipeSpec {
		let mut args: Vec<String> = [
			"-m",
			"yt_dlp",
			"--quiet",
			"--no-warnings",
			"--no-playlist",
			"-f",
		]
		.iter()
		.map(|s| (*s).to_owned())
		.collect();
		args.push(config.playback.pipe_format.clone());
		args.push("-o".to_owned());
		args.push("-".to_owned());
		if !config.worker.user_agent.is_empty() {
			args.push("--user-agent".to_owned());
			args.push(config.worker.user_agent.clone());
		}
		let cookie_args = if config.worker.cookies_browser.is_empty() {
			Vec::new()
		} else {
			vec![
				COOKIES_FROM_BROWSER.to_owned(),
				config.worker.cookies_browser.clone(),
			]
		};
		PipeSpec {
			python: python.to_path_buf(),
			args,
			cookie_args,
			work: Some(PipeWorkDirs::new(config.paths.pipe_work.clone())),
		}
	}

	/// Cookie の指定を外した起動方法を返す。SoundCloud の曲の PipeInput に使う。
	///
	/// - SoundCloud の取得にブラウザのログインの Cookie を使わないため。`args` はそのまま
	///
	/// # 戻り値
	/// `cookie_args` を空にした写し
	///
	/// # 例
	/// `let pipe = PipeInput::spawn(&spec.without_cookies(), url, &job)?;`
	pub fn without_cookies(&self) -> PipeSpec {
		PipeSpec {
			cookie_args: Vec::new(),
			..self.clone()
		}
	}
}

/// PipeInput の子のプロセスツリーを終わらせる口。複製しても同じ子を指す。
///
/// 呼び出し方:
/// ```ignore
/// let cancel = input.cancel_handle();
/// cancel.cancel(); // 子とその子孫が終わり、標準出力が閉じる
/// ```
#[derive(Clone)]
pub struct PipeCancel(Arc<PipeTree>);

/// 子ごとの Job と、取り消したかの印。
struct PipeTree {
	/// 子のプロセスツリーだけが入る Job。捨てるとツリーが終わる。取り消しで取り出して捨てる
	job: Mutex<Option<Job>>,
	cancelled: AtomicBool,
}

impl PipeCancel {
	/// 子ごとの Job から作る。
	///
	/// # 呼び出し例
	/// `let cancel = PipeCancel::new(tree);`
	fn new(job: Job) -> Self {
		Self(Arc::new(PipeTree {
			job: Mutex::new(Some(job)),
			cancelled: AtomicBool::new(false),
		}))
	}

	/// 子のプロセスツリーを終わらせる。2 回目以降は何もしない。
	///
	/// - 印を立ててから Job を捨てる (読み取り側が印を見て失敗として記録しないように)
	/// - Job の `KILL_ON_JOB_CLOSE` でツリーが終わる。待たずに返る
	///
	/// # 呼び出し例
	/// `cancel.cancel();`
	pub fn cancel(&self) {
		self.0.cancelled.store(true, Ordering::Release);
		let job = self
			.0
			.job
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
			.take();
		drop(job);
	}

	/// 取り消したか。
	///
	/// # 呼び出し例
	/// `if cancel.is_cancelled() { return; }`
	pub fn is_cancelled(&self) -> bool {
		self.0.cancelled.load(Ordering::Acquire)
	}
}

/// 子の標準出力を読み、終わりで子の終了コードを確かめる `Read`。
///
/// - EOF で一度だけ子の終了を確かめ、0 以外なら失敗を記録する。終わっていなければ確認を別のスレッドへ渡す
/// - EOF の後の読み取りは子に触れず EOF を返す (確認のスレッドへ子を渡した後のため)
/// - 読み取りのエラー (割り込みを除く) も失敗として記録する
/// - 捨てると中の `ChildContainer` が子を kill する。確認のスレッドへ渡した子は、そのスレッドが終わるときに kill する
/// - 取り消した後は、終わりもエラーも失敗として記録しない
struct PipeReader {
	container: ChildContainer,
	failure: ChunkFailure,
	cancel: PipeCancel,
	/// 標準出力の終わりを見て、終了コードの確認を始めたか
	at_eof: bool,
	/// 子の作業ディレクトリ。`container` (子の kill) より後に捨てるため最後に置く。
	/// 子の終了は別スレッドで進むため、捨てたときに消せないことが多い (次の片付けで消える)
	_work: Option<PipeWorkDir>,
}

/// 子の終了の確かめ方の結果。
enum ExitCheck {
	/// 終わっていて、終了コードを確かめ終えた (異常終了なら記録済み)
	Done,
	/// まだ終わっていない
	Running,
}

/// 子の終了を 1 回だけ確かめ、異常終了なら失敗を記録する。待たない。
///
/// - 取り消した後は記録しない (取り消しで kill した子は 0 以外で終わるため)
///
/// # 引数
/// - `child`: 子
/// - `failure`: 記録先
/// - `cancel`: 取り消しの口
///
/// # 戻り値
/// 終わっていれば `Done` (確かめられなかったときも、警告を残して `Done`)。まだなら `Running`
///
/// # 例
/// `if let ExitCheck::Running = check_exit_once(&mut child, &failure, &cancel) { ... }`
fn check_exit_once(child: &mut Child, failure: &ChunkFailure, cancel: &PipeCancel) -> ExitCheck {
	match child.try_wait() {
		Ok(Some(status)) if status.success() || cancel.is_cancelled() => ExitCheck::Done,
		Ok(Some(status)) => {
			let code = status
				.code()
				.map_or_else(|| "不明".to_owned(), |code| code.to_string());
			tracing::warn!(%code, "yt-dlp が異常終了しました");
			failure.record(ChunkError::Pipe(format!("終了コード {code}")));
			ExitCheck::Done
		}
		Ok(None) => ExitCheck::Running,
		Err(error) => {
			tracing::warn!(%error, "yt-dlp の終了を確かめられません");
			ExitCheck::Done
		}
	}
}

impl PipeReader {
	/// 標準出力の終わりで、子の終了を確かめる。2 回目以降は何もしない。待たない。
	///
	/// - 子が終わっていれば、その場で確かめて記録する
	/// - まだなら、子を `ChildContainer` から取り出して確認のスレッド (`watch_exit`) へ渡し、すぐに戻る。
	///   記録の確定 (`ChunkFailure::settling`) をそのスレッドが持つため、曲の終わりを読む側は確認の後に記録を見る
	/// - 取り消した後は確かめない
	///
	/// # 例
	/// `self.on_eof();`
	fn on_eof(&mut self) {
		if self.at_eof {
			return;
		}
		self.at_eof = true;
		if self.cancel.is_cancelled() {
			return;
		}
		let Some(child) = self.container.0.last_mut() else {
			return;
		};
		if let ExitCheck::Done = check_exit_once(child, &self.failure, &self.cancel) {
			return;
		}
		let Some(child) = self.container.0.pop() else {
			return;
		};
		watch_exit(child, self.failure.clone(), self.cancel.clone());
	}
}

/// 子の終了を `EXIT_WAIT` まで別のスレッドで確かめ、異常終了なら失敗を記録する。
///
/// - 確かめ終えるまで、記録の確定の印 (`ChunkFailure::settling`) を持つ
/// - `EXIT_WAIT` の間に終わらなければ警告だけ残す (終了コードが分からないため失敗にしない)
/// - 終わったら子を `ChildContainer` に入れて捨てる (終わっていなければ kill して回収する)
/// - スレッドを起動できなければ警告を残し、子を同じく捨てる (失敗は記録しない)
///
/// # 引数
/// - `child`: 標準出力を閉じた子
/// - `failure`: 記録先
/// - `cancel`: 取り消しの口
///
/// # 例
/// `watch_exit(child, self.failure.clone(), self.cancel.clone());`
fn watch_exit(child: Child, failure: ChunkFailure, cancel: PipeCancel) {
	let settling = failure.settling();
	let mut container = ChildContainer::from(child);
	let spawned = std::thread::Builder::new()
		.name(EXIT_WATCH_THREAD.to_owned())
		.spawn(move || {
			let deadline = Instant::now() + EXIT_WAIT;
			if let Some(child) = container.0.last_mut() {
				loop {
					if let ExitCheck::Done = check_exit_once(child, &failure, &cancel) {
						break;
					}
					if Instant::now() >= deadline {
						tracing::warn!("yt-dlp が標準出力を閉じた後も終わりません");
						break;
					}
					std::thread::sleep(EXIT_POLL);
				}
			}
			drop(container);
			drop(settling);
		});
	if let Err(error) = spawned {
		// 起動できなければ閉包ごと捨てられ、中の子は kill され、確定の印も下りる
		tracing::warn!(%error, "yt-dlp の終了を確かめるスレッドを起動できません");
	}
}

impl Read for PipeReader {
	/// 子の標準出力から読む。EOF で終了コードを確かめ、エラーは失敗として記録する。
	///
	/// - EOF の後は子に触れずに EOF を返す
	///
	/// # エラー
	/// 標準出力の読み取りのエラー
	fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
		if self.at_eof {
			return Ok(0);
		}
		match self.container.read(buf) {
			Ok(0) if !buf.is_empty() => {
				self.on_eof();
				Ok(0)
			}
			Ok(count) => Ok(count),
			Err(error) if error.kind() == ErrorKind::Interrupted => Err(error),
			Err(error) if self.cancel.is_cancelled() => {
				tracing::debug!(%error, "取り消した yt-dlp の標準出力を読めません");
				Err(error)
			}
			Err(error) => {
				tracing::warn!(%error, "yt-dlp の標準出力を読めません");
				self.failure.record(ChunkError::Pipe(error.to_string()));
				Err(error)
			}
		}
	}
}

/// 読み込みのスレッドの終わり方。リングの中身を読み切った後に読み手へ渡す。
enum RingEnd {
	/// 標準出力の終わり
	Eof,
	/// 標準出力の読み取りのエラー (種類と文言)
	Error(ErrorKind, String),
}

/// リングの中身と、書き手・読み手の状態。
struct RingState {
	/// 読み込んだがまだ読み手が読んでいないバイト列。`PIPE_RING_CAPACITY` までしか溜めない
	data: VecDeque<u8>,
	/// 書き手 (読み込みのスレッド) の終わり。None はまだ読み込み中
	end: Option<RingEnd>,
	/// 読み手 (入力) が捨てられたか。書き手はこれを見て読み込みをやめる
	closed: bool,
}

/// 子の標準出力を先に読み込んでおく有限のリング。読み込みのスレッドと読み手 (`RingReader`) が共有する。
struct Ring {
	capacity: usize,
	state: Mutex<RingState>,
	/// 中身が増えた、または書き手が終わった
	readable: Condvar,
	/// 空きができた、または読み手が捨てられた
	writable: Condvar,
}

impl Ring {
	/// 空のリングを作る。
	///
	/// # 引数
	/// - `capacity`: 溜める量の上限 (バイト)。0 は 1 として扱う
	///
	/// # 例
	/// `let ring = Arc::new(Ring::new(PIPE_RING_CAPACITY));`
	fn new(capacity: usize) -> Self {
		let capacity = capacity.max(1);
		Self {
			capacity,
			state: Mutex::new(RingState {
				data: VecDeque::with_capacity(capacity),
				end: None,
				closed: false,
			}),
			readable: Condvar::new(),
			writable: Condvar::new(),
		}
	}

	/// 状態をロックする。毒されていても中身を使う (片方の panic で、もう片方を止め続けないため)。
	///
	/// # 例
	/// `let state = ring.lock();`
	fn lock(&self) -> MutexGuard<'_, RingState> {
		self.state.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// 書き手の終わりを記録し、待っている読み手を起こす。
	///
	/// # 引数
	/// - `end`: 終わり方
	///
	/// # 例
	/// `ring.finish(RingEnd::Eof);`
	fn finish(&self, end: RingEnd) {
		self.lock().end = Some(end);
		self.readable.notify_all();
	}
}

/// 標準出力をリングへ読み込み続ける。読み込みのスレッドの本体。
///
/// - リングに空きがあるだけ読む (1 回は `PIPE_READ_BLOCK` まで)。空きが無ければ読み手が読むのを待つ
/// - EOF・読み取りのエラーは `PipeReader` が今までどおり扱い (終了コードの確認、失敗の記録)、
///   その後にリングへ終わりを記録する。読み手はリングの中身を読み切ってから終わりを受け取る
/// - 読み手が捨てられたら読み込みをやめる。戻ると `reader` が捨てられ、EOF の前なら子が kill される
///
/// # 引数
/// - `reader`: 子の標準出力
/// - `ring`: 書き込み先
///
/// # 例
/// `pump_stdout(reader, &ring);`
fn pump_stdout(mut reader: PipeReader, ring: &Ring) {
	// 途中で panic しても終わりを記録し、読み手 (ミキサー) が空のリングを待ち続けないようにする
	let _guard = PumpGuard(ring);
	let mut block = vec![0u8; PIPE_READ_BLOCK];
	loop {
		let room = {
			let mut state = ring.lock();
			loop {
				if state.closed {
					return;
				}
				let room = ring.capacity.saturating_sub(state.data.len());
				if room > 0 {
					break room;
				}
				state = ring
					.writable
					.wait(state)
					.unwrap_or_else(PoisonError::into_inner);
			}
		};
		let want = room.min(block.len());
		match reader.read(&mut block[..want]) {
			Ok(0) => {
				ring.finish(RingEnd::Eof);
				return;
			}
			Ok(count) => {
				ring.lock().data.extend(&block[..count]);
				ring.readable.notify_all();
			}
			Err(error) if error.kind() == ErrorKind::Interrupted => {}
			Err(error) => {
				ring.finish(RingEnd::Error(error.kind(), error.to_string()));
				return;
			}
		}
	}
}

/// 読み込みのスレッドを抜けるときに、まだ終わりを記録していなければエラーとして記録する印。
///
/// - 読み込みのスレッドが panic したとき、終わりの無いリングを読み手が待ち続けないようにする
/// - ふつうの終わり (EOF・エラー・読み手が捨てられた) では、記録済みか読み手が居ないため実害が無い
struct PumpGuard<'a>(&'a Ring);

impl Drop for PumpGuard<'_> {
	/// 終わりが無ければ `PUMP_ABORTED` のエラーを記録し、読み手を起こす。
	fn drop(&mut self) {
		let mut state = self.0.lock();
		if state.end.is_none() {
			state.end = Some(RingEnd::Error(ErrorKind::Other, PUMP_ABORTED.to_owned()));
		}
		drop(state);
		self.0.readable.notify_all();
	}
}

/// 読み込みのスレッドが終わりを記録せずに抜けたときの、読み手へ返すエラーの文言。
const PUMP_ABORTED: &str = "標準出力の読み込みのスレッドが異常終了しました";

/// リングから読む `Read`。ミキサー (と Songbird の入力の解析) が読む。
///
/// - 中身があればすぐ返す。空なら書き手が書くか終わるまで待つ (子の詰まりを待つのはこのときだけ)
/// - 書き手の終わりは、中身を読み切った後に返す (EOF は 0、エラーは同じ種類と文言の `io::Error`)
/// - 捨てると書き手を止める。書き手が終わる前なら取り消しの口で子のツリーを終わらせる
///   (子の書き込みの待ちで止まっている書き手も、書き手が消えて読み取りが返る)
struct RingReader {
	ring: Arc<Ring>,
	cancel: PipeCancel,
}

impl Read for RingReader {
	/// リングから読む。空なら書き手を待つ。
	///
	/// # エラー
	/// 書き手が標準出力の読み取りのエラーで終わったとき (中身を読み切った後)
	fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
		if buf.is_empty() {
			return Ok(0);
		}
		let mut state = self.ring.lock();
		loop {
			if !state.data.is_empty() {
				let count = buf.len().min(state.data.len());
				let (front, back) = state.data.as_slices();
				let head = count.min(front.len());
				buf[..head].copy_from_slice(&front[..head]);
				buf[head..count].copy_from_slice(&back[..count - head]);
				state.data.drain(..count);
				drop(state);
				self.ring.writable.notify_all();
				return Ok(count);
			}
			match &state.end {
				Some(RingEnd::Eof) => return Ok(0),
				Some(RingEnd::Error(kind, message)) => {
					return Err(IoError::new(*kind, message.clone()))
				}
				None => {}
			}
			state = self
				.ring
				.readable
				.wait(state)
				.unwrap_or_else(PoisonError::into_inner);
		}
	}
}

impl Drop for RingReader {
	/// 書き手を止める。書き手が終わる前なら子のツリーを終わらせる。
	///
	/// - 書き手の終わり (EOF) の後は終わらせない。終了コードの確認 (`watch_exit`) を邪魔しないため
	fn drop(&mut self) {
		let unfinished = {
			let mut state = self.ring.lock();
			state.closed = true;
			state.data.clear();
			state.end.is_none()
		};
		self.ring.writable.notify_all();
		if unfinished {
			self.cancel.cancel();
		}
	}
}

/// 標準出力をリングへ読み込むスレッドを起動し、リングから読む口を返す。
///
/// - スレッドを起動できなければ警告を残し、失敗 (`ChunkError::Pipe`) を記録して、読むとエラーを返す口にする
///   (起動に渡した `reader` は捨てられ、子は kill される)
///
/// # 引数
/// - `reader`: 子の標準出力
///
/// # 戻り値
/// リングから読む口
///
/// # 例
/// `let source = spawn_ring(self.reader);`
fn spawn_ring(reader: PipeReader) -> RingReader {
	let ring = Arc::new(Ring::new(PIPE_RING_CAPACITY));
	let failure = reader.failure.clone();
	let consumer = RingReader {
		ring: Arc::clone(&ring),
		cancel: reader.cancel.clone(),
	};
	let writer = Arc::clone(&ring);
	let spawned = std::thread::Builder::new()
		.name(STDOUT_THREAD.to_owned())
		.spawn(move || pump_stdout(reader, &writer));
	if let Err(error) = spawned {
		tracing::warn!(%error, "yt-dlp の標準出力を読み込むスレッドを起動できません");
		let message = format!("標準出力を読み込むスレッドを起動できません: {error}");
		failure.record(ChunkError::Pipe(message.clone()));
		ring.finish(RingEnd::Error(ErrorKind::Other, message));
	}
	consumer
}

/// 子の実行ファイルのパスを、作業ディレクトリを変えても同じものを指す形にする。
///
/// - 親のある相対パス (`worker/envs/.../python.exe`) は、Bot の作業ディレクトリを基準に絶対パスにする
/// - 区切りの無い名前 (`python`) は PATH から探すためそのまま。絶対パスにできなければそのまま
///
/// # 引数
/// - `program`: 実行ファイルのパス
///
/// # 戻り値
/// 起動に使うパス
///
/// # 例
/// `let program = absolute_program(&spec.python);`
fn absolute_program(program: &Path) -> PathBuf {
	let has_parent = program
		.parent()
		.is_some_and(|parent| !parent.as_os_str().is_empty());
	if !has_parent {
		return program.to_path_buf();
	}
	std::path::absolute(program).unwrap_or_else(|_| program.to_path_buf())
}

/// 子の作業ディレクトリを作る。置き場が無ければ None。
///
/// - 作れなければ警告を残して None を返す (再生は Bot の作業ディレクトリのまま続ける)
///
/// # 引数
/// - `dirs`: 置き場 (`PipeSpec::work`)
///
/// # 戻り値
/// 子の作業ディレクトリ。置き場が無いか作れなければ None
///
/// # 例
/// `let work = acquire_work_dir(spec.work.as_ref());`
fn acquire_work_dir(dirs: Option<&PipeWorkDirs>) -> Option<PipeWorkDir> {
	let dirs = dirs?;
	match dirs.acquire() {
		Ok(work) => Some(work),
		Err(error) => {
			tracing::warn!(root = %dirs.root().display(), %error, "yt-dlp の作業ディレクトリを作れません");
			None
		}
	}
}

/// 起動済みの子 (yt-dlp) と、その標準出力。
pub struct PipeInput {
	reader: PipeReader,
	activity: ReadActivity,
}

impl PipeInput {
	/// 子を起動して Job に入れる。
	///
	/// - 引数は `spec.args`、`spec.cookie_args`、`--`、`url` の順 (シェルを通さない)
	/// - `url` は http / https だけを受ける。`--` の後の最後の引数として渡す
	/// - 標準入力は閉じ、標準出力はパイプにする。標準エラーは読み取りスレッドへ渡す
	/// - `job` (Bot 全体) と子ごとの Job の両方に入れる。子ごとの Job は取り消しの口が持つ
	/// - `spec.work` があれば子ごとの作業ディレクトリを作って子の作業ディレクトリにし、python のパスを絶対パスにする
	///   (相対パスの解釈が作業ディレクトリで変わらないように。区切りの無い名前は PATH から探すためそのまま)。作れなければ警告を残し、Bot の作業ディレクトリのまま起動する
	///
	/// # 引数
	/// - `spec`: 起動方法
	/// - `url`: 動画の URL
	/// - `job`: 子を入れる Job
	///
	/// # エラー
	/// `url` が http / https の URL でない場合、起動に失敗した場合、Job へ入れるのに失敗した場合は
	/// `AudioError::Failed` (最後の場合は子を終わらせてから返す)。子ごとの Job を作れない場合も同じ。
	///
	/// # 例
	/// `let input = PipeInput::spawn(&spec, url, &job)?;`
	pub fn spawn(spec: &PipeSpec, url: &str, job: &Job) -> Result<PipeInput, AudioError> {
		check_url(url)?;
		let tree = Job::new()
			.map_err(|error| AudioError::Failed(format!("yt-dlp の Job を作れません: {error}")))?;
		let work = acquire_work_dir(spec.work.as_ref());
		let mut command = match &work {
			Some(work) => {
				let mut command = Command::new(absolute_program(&spec.python));
				command.current_dir(work.path());
				command
			}
			None => Command::new(&spec.python),
		};
		let mut child = command
			.args(&spec.args)
			.args(&spec.cookie_args)
			.arg(END_OF_OPTIONS)
			.arg(url)
			.stdin(Stdio::null())
			.stdout(Stdio::piped())
			.stderr(Stdio::piped())
			.creation_flags(priority::child_creation_flags() | CREATE_SUSPENDED)
			.spawn()
			.map_err(|error| AudioError::Failed(format!("yt-dlp を起動できません: {error}")))?;
		// 止めた状態で起動し、Job に入れてから動かす (ランチャーが本体を起動する前に入れるため)
		if let Err(error) = job
			.assign_std(&child)
			.and_then(|()| tree.assign_std(&child))
			.and_then(|()| suspended::resume_process(child.id()).map(|_| ()))
		{
			let _ = child.kill();
			let _ = child.wait();
			return Err(AudioError::Failed(format!(
				"yt-dlp を Job に入れられません: {error}"
			)));
		}
		if let Some(stderr) = child.stderr.take() {
			spawn_stderr_logger(stderr, url.to_owned());
		}
		Ok(PipeInput {
			reader: PipeReader {
				container: ChildContainer::from(child),
				failure: ChunkFailure::default(),
				cancel: PipeCancel::new(tree),
				at_eof: false,
				_work: work,
			},
			activity: ReadActivity::labeled(ACTIVITY_LABEL),
		})
	}

	/// 取り消しの口を返す。`into_input` の前に取っておき、曲を止めるときに `cancel` を呼ぶ。
	///
	/// # 例
	/// `let cancel = pipe.cancel_handle(); let input = pipe.into_input();`
	pub fn cancel_handle(&self) -> PipeCancel {
		self.reader.cancel.clone()
	}

	/// 読み取りの見張りを返す。`into_input` の前に取っておく。
	///
	/// # 例
	/// `let activity = pipe.read_activity(); let input = pipe.into_input();`
	pub fn read_activity(&self) -> ReadActivity {
		self.activity.clone()
	}

	/// 失敗の記録を返す。`into_input` の前に取っておき、曲の終わりに見る。
	///
	/// # 例
	/// `let failure = pipe.failure(); let input = pipe.into_input();`
	pub fn failure(&self) -> ChunkFailure {
		self.reader.failure.clone()
	}

	/// Songbird の入力にする。シークできない。
	///
	/// - 標準出力を読み込むスレッドを起動し、入力はそのリングから読む (`spawn_ring`)
	/// - 入力を捨てると子が終わる (標準出力の終わりの前なら子のツリーを終わらせる)
	///
	/// # 例
	/// `let input: Input = pipe.into_input();`
	pub fn into_input(self) -> Input {
		let source = spawn_ring(self.reader);
		let stream = AudioStream {
			input: Box::new(ReadOnlySource::new(WatchedSource::new(
				source,
				self.activity,
			))) as Box<dyn MediaSource>,
		};
		Input::Live(LiveInput::Raw(stream), None)
	}
}

/// 子に渡す URL を確かめる。
///
/// - URL として読めて、スキームが http / https であること
/// - エラーの文言に URL を入れない (署名などが入りうるため)
///
/// # エラー
/// 条件を満たさなければ `AudioError::Failed`
///
/// # 例
/// `check_url("https://www.youtube.com/watch?v=...")?;`
fn check_url(url: &str) -> Result<(), AudioError> {
	let parsed = url::Url::parse(url)
		.map_err(|error| AudioError::Failed(format!("yt-dlp に渡す URL が不正です: {error}")))?;
	if ALLOWED_SCHEMES.contains(&parsed.scheme()) {
		Ok(())
	} else {
		Err(AudioError::Failed(format!(
			"yt-dlp に渡せない URL のスキームです: {}",
			parsed.scheme()
		)))
	}
}

/// 子の標準エラーを 1 行ずつ `debug!` へ流すスレッドを起動する。
///
/// - 行に含まれる URL は伏せる
/// - 子が終わって標準エラーが閉じるとスレッドも終わる
///
/// # 引数
/// - `stderr`: 子の標準エラー
/// - `url`: 伏せる URL
fn spawn_stderr_logger(stderr: ChildStderr, url: String) {
	let spawned = std::thread::Builder::new()
		.name("pipe-stderr".to_owned())
		.spawn(move || {
			for line in BufReader::new(stderr).split(b'\n') {
				let Ok(line) = line else { break };
				let text = String::from_utf8_lossy(&line);
				let text = if url.is_empty() {
					text.into_owned()
				} else {
					text.replace(&url, URL_PLACEHOLDER)
				};
				tracing::debug!(target: "pipe", "yt-dlp: {}", text.trim_end());
			}
		});
	if let Err(error) = spawned {
		tracing::warn!(%error, "標準エラーの読み取りスレッドを起動できません");
	}
}
