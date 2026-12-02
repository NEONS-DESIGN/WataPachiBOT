"""
持ち時間 (request_budget) の試験。
- 期限は time.monotonic の値で、スレッドごとに持つ
- 実時間の待ちを避けるため、期限は begin / adopt で過去や遠い先の値にして確かめる
"""
import threading

import request_budget


def test_remaining_is_none_without_deadline():
	request_budget.end()
	assert request_budget.deadline() is None
	assert request_budget.remaining() is None
	# 期限が無ければ上限をそのまま返す
	assert request_budget.bound(30.0) == 30.0


def test_remaining_is_zero_or_less_after_deadline():
	request_budget.begin(-1.0)
	try:
		left = request_budget.remaining()
		assert left is not None and left <= 0
		# 期限を過ぎた後は、どんな上限も 0 以下に切られる
		assert request_budget.bound(30.0) <= 0
	finally:
		request_budget.end()


def test_bound_is_cut_by_remaining():
	request_budget.begin(5.0)
	try:
		bounded = request_budget.bound(30.0)
		assert 0 < bounded <= 5.0
		# 残りより小さい上限はそのまま
		assert request_budget.bound(0.5) == 0.5
	finally:
		request_budget.end()


def test_adopt_is_per_thread():
	request_budget.begin(100.0)
	try:
		main_deadline = request_budget.deadline()
		seen: dict[str, object] = {}

		def run() -> None:
			"""別スレッドで、最初の期限と adopt の後の期限を記録する"""
			seen["before"] = request_budget.deadline()
			request_budget.adopt(1.0)
			seen["after"] = request_budget.deadline()

		thread = threading.Thread(target=run)
		thread.start()
		thread.join(timeout=10)
		assert seen == {"before": None, "after": 1.0}
		# 別スレッドの adopt はメインスレッドの期限を変えない
		assert request_budget.deadline() == main_deadline
	finally:
		request_budget.end()


def test_end_clears_only_this_thread():
	request_budget.begin(100.0)
	try:
		job_deadline = request_budget.deadline()
		other: dict[str, object] = {}

		def run() -> None:
			"""別スレッドで期限を受け取って終える"""
			request_budget.adopt(job_deadline)
			request_budget.end()
			other["deadline"] = request_budget.deadline()

		thread = threading.Thread(target=run)
		thread.start()
		thread.join(timeout=10)
		assert other["deadline"] is None
		assert request_budget.deadline() == job_deadline
	finally:
		request_budget.end()
