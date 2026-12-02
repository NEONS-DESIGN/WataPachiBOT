//! ワーカーへ渡す優先度クラスの試験。
//! - 子の優先度クラスはプロセス全体の値のため、ほかの試験と混ざらないよう別の試験のバイナリにする

#[path = "support/python.rs"]
mod python;

use std::path::Path;
use std::time::Duration;

use watapachi_bot::config::ProcessPriority;
use watapachi_bot::platform::job::Job;
use watapachi_bot::platform::priority;
use watapachi_bot::resolver::process::{WorkerProcess, WorkerSpec};
use watapachi_bot::resolver::protocol::WorkerRequest;

/// 1 回の要求を待つ上限。
const CALL_LIMIT: Duration = Duration::from_secs(30);
/// ワーカーを閉じるときの猶予。
const CLOSE_GRACE: Duration = Duration::from_secs(5);
/// 偽のワーカーが環境変数を返す要求の URL。
const ENV_URL: &str = "https://www.youtube.com/watch?v=env";

/// 子の優先度クラスを決めると、ワーカーに環境変数でも渡すこと
/// (venv のランチャーが起動する本体の python が、自分のクラスを変えるため)。
#[tokio::test]
async fn worker_receives_priority_class_in_env() {
	let class = priority::class_of(ProcessPriority::AboveNormal);
	priority::set_child_class(class);
	let dir = tempfile::tempdir().expect("一時ディレクトリ");
	let spec = WorkerSpec {
		python: python::test_python(),
		script: Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake_worker.py"),
		args: vec![
			"--log".to_string(),
			dir.path().join("worker.log").display().to_string(),
		],
	};
	let job = Job::new().expect("Job を作れること");
	let mut worker = WorkerProcess::spawn(&spec, &job).expect("ワーカーを起動できること");
	let request = WorkerRequest::Resolve {
		url: ENV_URL.to_string(),
		format_id: None,
	};
	let value = worker.call(&request, CALL_LIMIT).await.expect("応答");
	assert_eq!(value["priority"], class.to_string(), "{value}");
	worker.close(CLOSE_GRACE).await;
}
