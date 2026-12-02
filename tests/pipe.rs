//! PipeInput の試験。偽の yt-dlp (tests/fixtures/fake_ytdlp.py) を子として起動する。
//! - 起動する python は support/python.rs で決める

#[path = "support/python.rs"]
mod python;
#[path = "support/wav.rs"]
mod wav;

use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use songbird::input::{Input, LiveInput};
use watapachi_bot::audio::backend::AudioError;
use watapachi_bot::audio::chunked::{ChunkError, ChunkFailure};
use watapachi_bot::audio::pipe::{PipeInput, PipeSpec};
use watapachi_bot::audio::pipe_work::PipeWorkDirs;
use watapachi_bot::platform::job::Job;

/// 偽 yt-dlp に渡す URL の土台。偽 yt-dlp は問い合わせの部分だけを読む。
const FIXTURE_URL: &str = "http://fixture.invalid/";

/// 偽 yt-dlp への指示を URL の問い合わせにする。
///
/// - `mode`: `file` (中身を書く) か `infinite` (PID を書いて無限に書く)
/// - `path`: 対象のファイル
fn fixture_url(mode: &str, path: &Path) -> String {
	url::Url::parse_with_params(FIXTURE_URL, [(mode, path.to_string_lossy())])
		.unwrap()
		.to_string()
}

/// tests/fixtures 以下のファイルの絶対パス (文字列)。
fn fixture(name: &str) -> String {
	Path::new(env!("CARGO_MANIFEST_DIR"))
		.join("tests/fixtures")
		.join(name)
		.to_string_lossy()
		.into_owned()
}

/// 偽 yt-dlp を起動する PipeSpec。
fn fake_spec() -> PipeSpec {
	PipeSpec {
		python: python::test_python(),
		args: vec![fixture("fake_ytdlp.py")],
		cookie_args: Vec::new(),
		work: None,
	}
}

/// `into_input` した入力のバイト列を最後まで読む。
fn read_all_raw(input: Input) -> Vec<u8> {
	let Input::Live(LiveInput::Raw(mut stream), None) = input else {
		panic!("Live(Raw) の入力であること");
	};
	let mut bytes = Vec::new();
	stream
		.input
		.read_to_end(&mut bytes)
		.expect("最後まで読めること");
	bytes
}

/// 指定した PID のプロセスが生きているか。
fn process_alive(pid: u32) -> bool {
	let output = Command::new("tasklist")
		.args(["/FI", &format!("PID eq {pid}"), "/NH"])
		.output()
		.expect("tasklist を実行できること");
	String::from_utf8_lossy(&output.stdout).contains(&pid.to_string())
}

/// ファイルが現れるまで待ち、PID を読む。
fn read_pid(path: &PathBuf) -> u32 {
	let deadline = Instant::now() + Duration::from_secs(30);
	loop {
		if let Ok(text) = std::fs::read_to_string(path) {
			if let Ok(pid) = text.trim().parse() {
				return pid;
			}
		}
		assert!(Instant::now() < deadline, "PID のファイルが現れない");
		std::thread::sleep(Duration::from_millis(50));
	}
}

#[test]
fn pipe_streams_child_stdout() {
	let dir = tempfile::tempdir().unwrap();
	let wav_path = dir.path().join("sine.wav");
	std::fs::write(&wav_path, wav::sine_wav(1.0)).unwrap();
	let job = Job::new().unwrap();
	let url = fixture_url("file", &wav_path);
	let input = PipeInput::spawn(&fake_spec(), &url, &job).unwrap();
	let failure = input.failure();
	let bytes = read_all_raw(input.into_input());
	assert_eq!(bytes, std::fs::read(&wav_path).unwrap());
	assert!(
		settled(&failure).get().is_none(),
		"終了コード 0 の子を失敗として記録した"
	);
}

/// 子が 0 以外の終了コードで終わったら、標準出力の終わりで失敗を記録すること。
///
/// - Songbird は入力の終わりと失敗を区別しないため、記録が無いと失敗した曲が `TrackEnded` になる
#[test]
fn pipe_nonzero_exit_records_failure() {
	// 問い合わせに file も infinite も無い URL。偽 yt-dlp は何も書かずに終了コード 2 で終わる。
	// Job は読み終えるまで残す (捨てると子が kill され、終了コードが変わる)
	let job = Job::new().unwrap();
	let input = PipeInput::spawn(&fake_spec(), FIXTURE_URL, &job).unwrap();
	let failure = input.failure();
	let bytes = read_all_raw(input.into_input());
	assert!(bytes.is_empty());
	let recorded = settled(&failure).get().expect("異常終了が記録されていない");
	assert!(
		matches!(*recorded, ChunkError::Pipe(_)),
		"想定外のエラー: {recorded:?}"
	);
}

#[test]
fn pipe_spawn_failure_is_audio_error() {
	let spec = PipeSpec {
		python: PathBuf::from("Z:/no/such/python.exe"),
		args: vec![],
		cookie_args: Vec::new(),
		work: None,
	};
	let result = PipeInput::spawn(&spec, FIXTURE_URL, &Job::new().unwrap());
	assert!(matches!(result, Err(AudioError::Failed(_))));
}

#[test]
fn dropping_input_ends_child() {
	let dir = tempfile::tempdir().unwrap();
	let pid_file = dir.path().join("pid");
	let job = Job::new().unwrap();
	let url = fixture_url("infinite", &pid_file);
	let input = PipeInput::spawn(&fake_spec(), &url, &job)
		.unwrap()
		.into_input();
	let pid = read_pid(&pid_file);
	assert!(process_alive(pid), "捨てる前は子が生きている");
	drop(input);
	let deadline = Instant::now() + Duration::from_secs(5);
	while process_alive(pid) {
		assert!(Instant::now() < deadline, "5 秒以内に子が終わらない");
		std::thread::sleep(Duration::from_millis(100));
	}
}

/// 子は置き場の下の専用のディレクトリで動き、捨てた後に残した断片は次の起動の片付けで消えること。
///
/// - yt-dlp は HLS の断片を作業ディレクトリへ書くため、取り消しで残った断片を Bot の実行ディレクトリに散らかさない
#[test]
fn child_runs_in_own_work_dir_and_leftovers_are_swept() {
	let dir = tempfile::tempdir().unwrap();
	let root = dir.path().join("pipe-work");
	let dirs = PipeWorkDirs::new(root.clone());
	dirs.prepare().unwrap();
	let spec = PipeSpec {
		work: Some(dirs.clone()),
		..fake_spec()
	};
	let pid_file = dir.path().join("pid");
	let cwd_file = dir.path().join("cwd");
	let url = url::Url::parse_with_params(
		FIXTURE_URL,
		[
			("frag", cwd_file.to_string_lossy()),
			("infinite", pid_file.to_string_lossy()),
		],
	)
	.unwrap()
	.to_string();
	let job = Job::new().unwrap();
	let input = PipeInput::spawn(&spec, &url, &job).unwrap().into_input();
	let pid = read_pid(&pid_file);
	let cwd = PathBuf::from(std::fs::read_to_string(&cwd_file).unwrap());
	assert_eq!(
		std::fs::canonicalize(cwd.parent().unwrap()).unwrap(),
		std::fs::canonicalize(&root).unwrap(),
		"子の作業ディレクトリは置き場の直下"
	);
	assert!(cwd.join("--Frag1").is_file());
	drop(input);
	let deadline = Instant::now() + Duration::from_secs(5);
	while process_alive(pid) {
		assert!(Instant::now() < deadline, "5 秒以内に子が終わらない");
		std::thread::sleep(Duration::from_millis(100));
	}
	// 捨てたときに消せなかった (子がまだ終わっていなかった) ものも、次の起動の前の片付けで消える。
	// ウイルス対策などが一瞬つかむことがあるため、期限まで片付けを繰り返す
	let deadline = Instant::now() + Duration::from_secs(5);
	loop {
		let next = dirs.acquire().unwrap();
		assert!(next.path().is_dir());
		if !cwd.exists() {
			break;
		}
		assert!(
			Instant::now() < deadline,
			"前の子のディレクトリが残っている"
		);
		std::thread::sleep(Duration::from_millis(100));
	}
}

/// 取り消しで子が終わり、読み取りが終わること。取り消した子は失敗として記録しないこと。
///
/// - ミキサーが読み取りで止まっていても、取り消しで書き手が消えて読み取りが返る
#[test]
fn cancel_ends_child_without_failure() {
	let dir = tempfile::tempdir().unwrap();
	let pid_file = dir.path().join("pid");
	let job = Job::new().unwrap();
	let url = fixture_url("infinite", &pid_file);
	let input = PipeInput::spawn(&fake_spec(), &url, &job).unwrap();
	let failure = input.failure();
	let cancel = input.cancel_handle();
	let pid = read_pid(&pid_file);
	assert!(!cancel.is_cancelled());
	let reader = std::thread::spawn(move || {
		let Input::Live(LiveInput::Raw(mut stream), None) = input.into_input() else {
			panic!("Live(Raw) の入力であること");
		};
		let mut sink = Vec::new();
		// 取り消しの後は EOF かエラーで終わる。どちらでもよい
		let _ = stream.input.read_to_end(&mut sink);
	});
	cancel.cancel();
	assert!(cancel.is_cancelled());
	let deadline = Instant::now() + Duration::from_secs(5);
	while !reader.is_finished() {
		assert!(
			Instant::now() < deadline,
			"取り消しの後も読み取りが終わらない"
		);
		std::thread::sleep(Duration::from_millis(50));
	}
	reader.join().unwrap();
	while process_alive(pid) {
		assert!(Instant::now() < deadline, "取り消しで子が終わらない");
		std::thread::sleep(Duration::from_millis(100));
	}
	assert!(
		settled(&failure).get().is_none(),
		"取り消した子を失敗として記録した: {:?}",
		settled(&failure).get()
	);
}

#[test]
fn dropping_job_ends_child() {
	let dir = tempfile::tempdir().unwrap();
	let pid_file = dir.path().join("pid");
	let job = Job::new().unwrap();
	let url = fixture_url("infinite", &pid_file);
	let input = PipeInput::spawn(&fake_spec(), &url, &job).unwrap();
	let pid = read_pid(&pid_file);
	drop(job);
	let deadline = Instant::now() + Duration::from_secs(5);
	while process_alive(pid) {
		assert!(Instant::now() < deadline, "Job の破棄で子が終わらない");
		std::thread::sleep(Duration::from_millis(100));
	}
	drop(input);
}

#[test]
fn spawn_rejects_option_like_url() {
	let result = PipeInput::spawn(&fake_spec(), "--exec=calc", &Job::new().unwrap());
	assert!(matches!(result, Err(AudioError::Failed(_))));
}

#[test]
fn spawn_rejects_non_http_url() {
	let dir = tempfile::tempdir().unwrap();
	let wav_path = dir.path().join("sine.wav");
	std::fs::write(&wav_path, wav::sine_wav(0.1)).unwrap();
	let url = url::Url::from_file_path(&wav_path).unwrap().to_string();
	assert!(url.starts_with("file:///"));
	let result = PipeInput::spawn(&fake_spec(), &url, &Job::new().unwrap());
	assert!(matches!(result, Err(AudioError::Failed(_))));
}

#[test]
fn spec_from_config_builds_ytdlp_args() {
	let mut config = watapachi_bot::config::Config::load(
		&Path::new(env!("CARGO_MANIFEST_DIR")).join("config.example.toml"),
	)
	.unwrap();
	config.worker.cookies_browser = "firefox".to_owned();
	// 設定の paths.worker_python ではなく、引数で渡した python が使われる
	let python = Path::new("worker/envs/20261118-040000/Scripts/python.exe");
	let spec = PipeSpec::from_config(&config, python);
	assert_ne!(spec.python, config.paths.worker_python);
	assert_eq!(spec.python, python);
	assert_eq!(&spec.args[..2], ["-m", "yt_dlp"]);
	assert!(spec.args.windows(2).any(|w| w == ["-o", "-"]));
	// 子の作業ディレクトリの置き場は paths.pipe_work
	assert_eq!(
		spec.work.as_ref().map(|work| work.root().to_path_buf()),
		Some(config.paths.pipe_work.clone())
	);
	// Cookie の指定は別の欄に持ち、SoundCloud 用の写しでは外れる
	assert_eq!(spec.cookie_args, ["--cookies-from-browser", "firefox"]);
	assert!(!spec.args.contains(&"--cookies-from-browser".to_owned()));
	let without = spec.without_cookies();
	assert!(without.cookie_args.is_empty());
	assert_eq!(without.args, spec.args);
	assert_eq!(without.python, spec.python);
	config.worker.cookies_browser.clear();
	assert!(PipeSpec::from_config(&config, python)
		.cookie_args
		.is_empty());
}

/// 起動の引数は `args`、`cookie_args`、`--`、URL の順に並ぶこと。
#[test]
fn spawn_appends_cookie_args_before_url() {
	let dir = tempfile::tempdir().unwrap();
	let wav_path = dir.path().join("a.wav");
	std::fs::write(&wav_path, wav::sine_wav(0.1)).unwrap();
	let args_path = dir.path().join("args.txt");
	let encode = |path: &Path| -> String {
		url::form_urlencoded::byte_serialize(path.to_string_lossy().as_bytes()).collect()
	};
	let url = format!(
		"http://fixture.invalid/?file={}&args={}",
		encode(&wav_path),
		encode(&args_path)
	);
	let spec = PipeSpec {
		cookie_args: vec!["--cookies-from-browser".to_owned(), "firefox".to_owned()],
		..fake_spec()
	};
	// Job を捨てると子が終わるため、読み終えるまで持つ
	let job = Job::new().unwrap();
	let input = PipeInput::spawn(&spec, &url, &job).unwrap();
	assert!(!read_all_raw(input.into_input()).is_empty());
	let recorded = std::fs::read_to_string(&args_path).unwrap();
	let recorded: Vec<&str> = recorded.lines().collect();
	assert_eq!(
		recorded,
		vec!["--cookies-from-browser", "firefox"],
		"偽 yt-dlp は python の後のスクリプトのパスを数えない"
	);
}

/// 標準出力を閉じた後に `delay_secs` 秒残って `code` で終わる子の起動方法。
///
/// - 先に 16 バイト書き、標準出力を閉じる。読み手は EOF を見た時点で子がまだ生きている
fn lingering_spec(delay_secs: f64, code: i32) -> PipeSpec {
	let script = format!(
		"import os, sys, time\n\
		 sys.stdout.buffer.write(b'x' * 16)\n\
		 sys.stdout.buffer.flush()\n\
		 os.close(1)\n\
		 time.sleep({delay_secs})\n\
		 os._exit({code})\n"
	);
	PipeSpec {
		python: python::test_python(),
		args: vec!["-c".to_owned(), script],
		cookie_args: Vec::new(),
		work: None,
	}
}

/// EOF の読み取りは子の終了を待たずにすぐ返り、異常終了は曲の終わりを読む側 (`wait_settled` の後の `failure.get`) で記録として見えること。
///
/// - 読み取りはミキサーのスレッドで行われるため、子の終了を待つとほかのギルドの曲も遅れる
#[test]
fn eof_does_not_wait_for_child_exit_and_failure_is_still_seen() {
	let job = Job::new().unwrap();
	let input = PipeInput::spawn(&lingering_spec(0.3, 3), FIXTURE_URL, &job).unwrap();
	let failure = input.failure();
	let Input::Live(LiveInput::Raw(mut stream), None) = input.into_input() else {
		panic!("Live(Raw) の入力であること");
	};
	let mut total = 0;
	let mut buf = [0u8; 64];
	let eof_read = loop {
		let began = Instant::now();
		let count = stream.input.read(&mut buf).unwrap();
		if count == 0 {
			break began.elapsed();
		}
		total += count;
	};
	assert_eq!(total, 16);
	assert!(
		eof_read < Duration::from_millis(150),
		"EOF の読み取りが子の終了を待った: {eof_read:?}"
	);
	let recorded = settled(&failure)
		.get()
		.expect("EOF の後に終わった子の異常終了が記録されていない");
	assert!(
		matches!(*recorded, ChunkError::Pipe(_)),
		"想定外のエラー: {recorded:?}"
	);
	// EOF の後の読み取りも EOF を返す
	assert_eq!(stream.input.read(&mut buf).unwrap(), 0);
}

/// EOF の後に 0 で終わった子は失敗として記録しないこと。
#[test]
fn lingering_child_with_zero_exit_is_not_failure() {
	let job = Job::new().unwrap();
	let input = PipeInput::spawn(&lingering_spec(0.2, 0), FIXTURE_URL, &job).unwrap();
	let failure = input.failure();
	let bytes = read_all_raw(input.into_input());
	assert_eq!(bytes.len(), 16);
	assert!(
		settled(&failure).get().is_none(),
		"終了コード 0 の子を失敗として記録した: {:?}",
		settled(&failure).get()
	);
}

/// 標準出力へ `size` バイトを一度に書いて 0 で終わる子の起動方法。書く前に PID を `pid_file` へ書く。
fn burst_spec(pid_file: &Path, size: usize) -> PipeSpec {
	let path = pid_file.to_string_lossy().into_owned();
	let script = format!(
		"import os, sys\n\
		 open({path:?}, 'w').write(str(os.getpid()))\n\
		 sys.stdout.buffer.write(b'y' * {size})\n\
		 sys.stdout.buffer.flush()\n\
		 sys.exit(0)\n"
	);
	PipeSpec {
		python: python::test_python(),
		args: vec!["-c".to_owned(), script],
		cookie_args: Vec::new(),
		work: None,
	}
}

/// 入力が読む前に、標準出力をリングへ先に読み込んでおくこと。
///
/// - 読み手 (ミキサー) が読まなくても、リングに収まる量なら子は書き終えて終われる
///   (ミキサーのスレッドが OS のパイプの小さな詰まりを直に待たないため)
#[test]
fn stdout_is_read_ahead_into_ring() {
	/// リング (256KiB) に収まり、OS のパイプの持ち分より大きい量
	const BURST: usize = 192 * 1024;
	let dir = tempfile::tempdir().unwrap();
	let pid_file = dir.path().join("pid");
	let job = Job::new().unwrap();
	let input = PipeInput::spawn(&burst_spec(&pid_file, BURST), FIXTURE_URL, &job).unwrap();
	let failure = input.failure();
	let Input::Live(LiveInput::Raw(mut stream), None) = input.into_input() else {
		panic!("Live(Raw) の入力であること");
	};
	let pid = read_pid(&pid_file);
	// まだ 1 バイトも読んでいないのに、子が書き終えて終わる
	let deadline = Instant::now() + Duration::from_secs(10);
	while process_alive(pid) {
		assert!(
			Instant::now() < deadline,
			"読み手が読むまで子が書き終えられない"
		);
		std::thread::sleep(Duration::from_millis(50));
	}
	let mut bytes = Vec::new();
	stream.input.read_to_end(&mut bytes).unwrap();
	assert_eq!(bytes.len(), BURST);
	assert!(bytes.iter().all(|byte| *byte == b'y'));
	assert!(
		settled(&failure).get().is_none(),
		"終了コード 0 の子を失敗として記録した: {:?}",
		settled(&failure).get()
	);
}

/// リングより大きい出力も、読み手が読み進めればすべて順に届くこと。
#[test]
fn output_larger_than_ring_arrives_in_order() {
	let dir = tempfile::tempdir().unwrap();
	let path = dir.path().join("big.bin");
	let content: Vec<u8> = (0..(1024 * 1024 + 123)).map(|i| (i % 251) as u8).collect();
	std::fs::write(&path, &content).unwrap();
	let job = Job::new().unwrap();
	let input = PipeInput::spawn(&fake_spec(), &fixture_url("file", &path), &job).unwrap();
	let failure = input.failure();
	let bytes = read_all_raw(input.into_input());
	assert_eq!(bytes.len(), content.len());
	assert!(bytes == content, "中身が違う");
	assert!(settled(&failure).get().is_none());
}

/// 失敗の記録が確定するまで待って返す (`ChunkFailure::wait_settled` の同期の代わり。上限 2 秒)。
fn settled(failure: &ChunkFailure) -> &ChunkFailure {
	let started = Instant::now();
	while failure.is_settling() && started.elapsed() < Duration::from_secs(2) {
		std::thread::sleep(Duration::from_millis(10));
	}
	failure
}
