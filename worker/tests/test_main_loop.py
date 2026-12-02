"""
ワーカーのメインループの試験。
- worker.py を子プロセスとして起動し、不正な入力を送っても 1 行の応答が返り、ループが続くことを確かめる
- 標準出力はプロトコル専用で、各行が JSON として読める
"""
import json

import pytest

from test_worker import WorkerProcess


@pytest.fixture
def child(tmp_path):
	"""ワーカーを起動し、試験後に必ず終了させる"""
	instance = WorkerProcess(tmp_path)
	yield instance
	if instance.proc.poll() is None:
		instance.proc.kill()
	instance.proc.wait(timeout=10)
	for stream in (instance.proc.stdin, instance.proc.stdout, instance.proc.stderr):
		if stream:
			stream.close()


@pytest.mark.parametrize(
	"payload",
	[
		pytest.param(b"\xff\xfe\x80 not utf-8", id="invalid_utf8"),
		pytest.param(b"[]", id="json_array"),
		pytest.param(b'"x"', id="json_string"),
	],
)
def test_invalid_input_returns_one_failure_line(child, payload):
	response = child.send_raw(payload)
	assert response["ok"] is False
	assert response["id"] is None
	assert response["error"]["code"] == "internal"
	assert isinstance(response["error"]["message"], str)


def test_loop_survives_invalid_inputs_and_stdout_is_all_json(child):
	proc = child.proc
	assert proc.stdin is not None and proc.stdout is not None
	payloads = [b"\xff\xfe\x80", b"[]", b'"x"', json.dumps({"op": "ping", "id": 1}).encode("utf-8")]
	for payload in payloads:
		proc.stdin.write(payload + b"\n")
	proc.stdin.flush()
	lines = [proc.stdout.readline() for _ in payloads]
	# 標準出力の各行が 1 行の JSON として読める (入力 1 行につき応答 1 行)
	responses = [json.loads(line.decode("utf-8")) for line in lines]
	assert [r["ok"] for r in responses] == [False, False, False, True]
	assert [r["id"] for r in responses] == [None, None, None, 1]
	assert isinstance(responses[3]["result"]["pid"], int)
