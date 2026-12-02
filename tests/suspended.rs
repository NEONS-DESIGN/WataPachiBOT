//! 止めた状態で起動した子プロセスの再開 (`platform::suspended`) の試験。

#[path = "support/python.rs"]
mod python;

use std::os::windows::process::CommandExt;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use watapachi_bot::platform::suspended::{self, CREATE_SUSPENDED};
use watapachi_bot::platform::CREATE_NO_WINDOW;

/// 止めた子が終わっていないことを確かめるまでの待ち。
const SUSPENDED_CHECK: Duration = Duration::from_millis(500);
/// 再開した子が終わるまでの上限。
const EXIT_LIMIT: Duration = Duration::from_secs(30);
/// 終わりを見直す間隔。
const POLL: Duration = Duration::from_millis(20);

/// 止めた状態で起動した子は、再開するまで終わらず、再開すると最後まで動くこと。
#[test]
fn suspended_child_runs_only_after_resume() {
	let mut child = Command::new(python::test_python())
		.args(["-c", "pass"])
		.stdin(Stdio::null())
		.stdout(Stdio::null())
		.stderr(Stdio::null())
		.creation_flags(CREATE_NO_WINDOW | CREATE_SUSPENDED)
		.spawn()
		.expect("起動できること");
	std::thread::sleep(SUSPENDED_CHECK);
	assert!(
		child.try_wait().expect("状態を読めること").is_none(),
		"止めた子が終わった"
	);

	let resumed = suspended::resume_process(child.id()).expect("再開できること");
	assert!(resumed >= 1);
	let began = Instant::now();
	let status = loop {
		if let Some(status) = child.try_wait().expect("状態を読めること") {
			break status;
		}
		assert!(began.elapsed() < EXIT_LIMIT, "再開した子が終わらない");
		std::thread::sleep(POLL);
	};
	assert!(status.success(), "{status:?}");
}

/// 無いプロセスの再開はエラーになること。
#[test]
fn resume_of_missing_process_fails() {
	// 4 の倍数でない番号は Windows のプロセスの番号にならない
	assert!(suspended::resume_process(3).is_err());
}
