//! HlsRequest / HlsStream の試験。試験の HLS の配信 (127.0.0.1 の http) を使い、外部のネットワークは使わない。
//!
//! - 断片は ffmpeg で作った合成の正弦波 (`tests/fixtures/hls/`、16 断片で約 30 秒)
//! - symphonia を使う試験は同期で読むため、多重スレッドの実行器で `block_in_place` の中で動かす
//! - 時間の判定は余裕を大きく取る (負荷の高い PC でも通るように)

#[path = "support/hls_input.rs"]
mod hls_input_support;
#[path = "support/hls_server.rs"]
mod hls_server;

use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;
use std::time::{Duration, Instant};

use hls_input_support::*;
use songbird::input::Compose;
use symphonia::core::formats::{SeekMode, SeekTo};
use symphonia::core::units::Time;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::runtime::Handle;
use watapachi_bot::audio::chunked::ChunkError;
use watapachi_bot::audio::hls::{parse_fragment, parse_init, HlsError, HlsRequest, HlsStream};
use watapachi_bot::domain::{ResolveError, ResolveErrorCode};

/// io::Error から ChunkError を取り出す。
fn chunk_error(error: &std::io::Error) -> Option<&ChunkError> {
	error.get_ref().and_then(|e| e.downcast_ref::<ChunkError>())
}

/// 条件が成り立つまで最大 `limit` 待つ。
async fn wait_until(limit: Duration, mut condition: impl FnMut() -> bool) -> bool {
	let began = Instant::now();
	while began.elapsed() < limit {
		if condition() {
			return true;
		}
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
	condition()
}

#[tokio::test]
async fn reads_whole_file_identical_to_remuxed_layout() {
	let (server, index) = fixture_index().await;
	let bytes = read_all(request(&server, &index).into_stream()).await;
	assert_eq!(bytes.len() as u64, index.total_len());
	assert_eq!(bytes, expected_virtual_bytes(&server, &index));
}

#[tokio::test]
async fn head_reads_do_not_hit_network() {
	let (server, index) = fixture_index().await;
	let mut stream = request(&server, &index).into_stream();
	let before = server.requests().len();
	let mut buf = vec![0; index.head().len()];
	stream.read_exact(&mut buf).await.unwrap();
	assert_eq!(buf, index.head().to_vec());
	// 戻って見出しの途中を読んでも通信しない
	stream.seek(SeekFrom::Start(4)).await.unwrap();
	let mut part = vec![0; 4];
	stream.read_exact(&mut part).await.unwrap();
	assert_eq!(&part, b"ftyp");
	assert_eq!(server.requests().len(), before);
}

/// 全長より先の読み取りは 0 バイト (終端) で、通信しないこと。
#[tokio::test]
async fn reads_past_end_return_eof() {
	let (server, index) = fixture_index().await;
	let mut stream = request(&server, &index).into_stream();
	let before = server.requests().len();
	let end = stream.seek(SeekFrom::End(0)).await.unwrap();
	assert_eq!(end, index.total_len());
	let mut buf = vec![0; 16];
	assert_eq!(stream.read(&mut buf).await.unwrap(), 0);
	stream
		.seek(SeekFrom::Start(index.total_len() + 1000))
		.await
		.unwrap();
	assert_eq!(stream.read(&mut buf).await.unwrap(), 0);
	assert_eq!(server.requests().len(), before);
}

/// 頭から読むと、各断片の中身をちょうど 1 回ずつ、中身の範囲だけ取ること (断片の境目で次の断片の中身の先頭から先読みする)。
#[tokio::test]
async fn sequential_read_fetches_each_payload_once_and_crosses_boundaries() {
	let (server, index) = fixture_index().await;
	let mark = server.requests().len();
	let bytes = read_all(request(&server, &index).into_stream()).await;
	assert_eq!(bytes, expected_virtual_bytes(&server, &index));
	let requests = &server.requests()[mark..];
	for (i, segment) in index.segments().iter().enumerate() {
		let mut ranges: Vec<(u64, u64)> = requests
			.iter()
			.filter(|r| r.path == server.segment_path(i))
			.map(|r| r.range.expect("Range の無い要求"))
			.collect();
		ranges.sort();
		assert_eq!(ranges[0].0, segment.payload_start(), "断片 {i}: {ranges:?}");
		assert_eq!(
			ranges.last().unwrap().1,
			segment.file_len() - 1,
			"断片 {i}: {ranges:?}"
		);
		assert!(
			ranges.windows(2).all(|w| w[0].1 + 1 == w[1].0),
			"断片 {i} の範囲が重なるか抜けている: {ranges:?}"
		);
		assert!(ranges
			.iter()
			.all(|(a, b)| b - a < CHUNK_SIZE && *a >= segment.payload_start()));
	}
	// 一覧も初期化の断片も取らない
	assert_eq!(server.playlist_fetches(), 0);
	assert!(requests.iter().all(|r| r.path != "/init.mp4"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn symphonia_seek_far_reads_only_target_segment_body() {
	let (server, index) = fixture_index().await;
	let req = request(&server, &index);
	let total = index.total_len();
	tokio::task::block_in_place(|| {
		let (mut format, track) = open_with_symphonia(req, total);
		// 開くときに始めた取得 (中身の先頭) が落ち着くのを待ってから数える
		assert!(wait_for_quiet(&server), "開いた後の取得が落ち着かない");
		let before = server.body_bytes_served();
		let mark = server.requests().len();
		let seeked = format
			.seek(
				SeekMode::Accurate,
				SeekTo::Time {
					time: Time::try_from_secs_f64(25.0).unwrap(),
					track_id: Some(track),
				},
			)
			.unwrap();
		let actual = seconds_of(format.as_ref(), track, seeked.actual_ts);
		assert!((actual - 25.0).abs() < 0.1, "シークの先 {actual}");
		decode_one_packet(&mut format);
		// 読んだ後に始めた先読みも数に入れる
		assert!(wait_for_quiet(&server), "シークの後の取得が落ち着かない");
		let target = segment_containing(&index, Duration::from_secs(25));
		let target_index = index_of(&index, target);
		let served = server.body_bytes_served() - before;
		assert!(
			served <= target.payload_len() + CHUNK_SLACK,
			"読んだ量 {served} / 狙いの断片の中身 {}",
			target.payload_len()
		);
		let segments = server.segments_requested_since(mark);
		assert!(!segments.is_empty());
		assert!(
			segments.iter().all(|i| *i >= target_index),
			"狙い {target_index} より前の断片を取った: {segments:?}"
		);
	});
}

/// 開き、20 秒へシークして 1 パケット読んだ後、`secs` へシークし、近くに着いてパケットを読めることを確かめる。
fn assert_seek_lands_near(request: HlsRequest, secs: f64) {
	let (mut format, track) = open_through_adapter(request);
	let first = format
		.seek(
			SeekMode::Accurate,
			SeekTo::Time {
				time: Time::try_from_secs_f64(20.0).unwrap(),
				track_id: Some(track),
			},
		)
		.unwrap();
	assert!((seconds_of(format.as_ref(), track, first.actual_ts) - 20.0).abs() < 0.1);
	decode_one_packet(&mut format);
	let seeked = format
		.seek(
			SeekMode::Accurate,
			SeekTo::Time {
				time: Time::try_from_secs_f64(secs).unwrap(),
				track_id: Some(track),
			},
		)
		.unwrap();
	let actual = seconds_of(format.as_ref(), track, seeked.actual_ts);
	assert!((actual - secs).abs() < 0.05, "{secs} へのシークが {actual}");
	let packet = decode_one_packet(&mut format);
	assert!(!packet.data.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seek_edge_cases_do_not_panic() {
	// 境目の近く、最後から 2 つ目の断片の中、最後の断片の中、後ろへ読んだ後の前へ
	for secs in [2.0, 28.9, 29.99, 0.0] {
		let (server, index) = fixture_index().await;
		let req = request(&server, &index);
		tokio::task::block_in_place(|| assert_seek_lands_near(req, secs));
	}
	// 全長の先へのシークは、panic せずにエラーになる
	let (server, index) = fixture_index().await;
	let req = request(&server, &index);
	tokio::task::block_in_place(|| {
		let (mut format, track) = open_through_adapter(req);
		let result = format.seek(
			SeekMode::Accurate,
			SeekTo::Time {
				time: Time::try_from_secs_f64(31.0).unwrap(),
				track_id: Some(track),
			},
		);
		assert!(result.is_err(), "全長の先へのシークが成功した: {result:?}");
	});
}

#[tokio::test]
async fn refreshes_urls_on_403_and_keeps_position() {
	let (server, index) = fixture_index().await;
	server.forbid_after(5); // 5 件目から古い URL を 403 にする
	let refresher = server.fresh_refresher();
	let req = request_with_refresher(&server, &index, refresher.clone());
	let failure = req.failure();
	let mark = server.requests().len();
	let bytes = read_all(req.into_stream()).await;
	assert_eq!(bytes, expected_virtual_bytes(&server, &index));
	assert_eq!(server.playlist_fetches(), 1);
	assert_eq!(refresher.calls(), 1);
	assert!(failure.get().is_none());
	// 取り直した後の断片の要求は、新しい URL (取り直しの回数の問い合わせ付き) を使う
	let requests = &server.requests()[mark..];
	let playlist_at = requests
		.iter()
		.position(|r| r.path == "/playlist.m3u8")
		.unwrap();
	assert!(requests[playlist_at + 1..]
		.iter()
		.all(|r| r.query.as_deref().is_some_and(|q| q.contains("gen=1"))));
}

#[tokio::test]
async fn refresh_with_changed_extinf_fails_input() {
	let (server, index) = fixture_index().await;
	server.forbid_after(3);
	server.alter_next_playlist_extinf(); // 取り直しの一覧の 1 つの EXTINF を変える
	let failure = read_until_error(request_with_refresher(
		&server,
		&index,
		server.fresh_refresher(),
	))
	.await;
	let failure = failure.expect("失敗が記録されていない");
	assert!(
		matches!(*failure, ChunkError::PlaylistChanged),
		"想定外のエラー: {failure:?}"
	);
	// 文言に URL (署名を含む) を出さない
	assert!(!failure.to_string().contains(hls_server::TEST_HOST));
	// 差し替えなかったため、取り直しの後に新しい URL で取得していない
	assert!(server
		.requests()
		.iter()
		.all(|r| !r.query.as_deref().is_some_and(|q| q.contains("gen="))));
}

/// 取り直しの後の断片の数が違えば失敗にすること。
#[tokio::test]
async fn refresh_with_changed_segment_count_fails_input() {
	let (server, index) = fixture_index().await;
	server.forbid_after(3);
	// 最後の断片を一覧から落とす
	let text = String::from_utf8(server.file("/playlist.m3u8").to_vec()).unwrap();
	let mut lines: Vec<&str> = text.lines().collect();
	let last = lines.iter().rposition(|l| l.starts_with("seg")).unwrap();
	lines.drain(last - 1..=last);
	server.replace_file("/playlist.m3u8", lines.join("\n").into_bytes());
	let failure = read_until_error(request_with_refresher(
		&server,
		&index,
		server.fresh_refresher(),
	))
	.await
	.expect("失敗が記録されていない");
	assert!(
		matches!(*failure, ChunkError::PlaylistChanged),
		"{failure:?}"
	);
}

/// 目録の期限が今から margin 以内なら、先読みのときに一覧を取り直すこと。最初の読み取りは取り直しを待たずに今の URL で取ること。
#[tokio::test]
async fn refresh_before_expiry_margin() {
	let (server, index) = fixture_index_expiring_in(Duration::from_secs(10)).await;
	let mark = server.requests().len();
	let refresher = server.fresh_refresher();
	let bytes =
		read_some(request_with_refresher(&server, &index, refresher.clone()).into_stream()).await;
	assert_eq!(
		bytes[..],
		expected_virtual_bytes(&server, &index)[..bytes.len()]
	);
	// 取り直しは先読みが別のタスクで始め、先読みは待たない。終わるのを待ってから数える
	let refreshed = wait_until(Duration::from_secs(3), || server.playlist_fetches() >= 1).await;
	assert!(refreshed, "一覧を取り直していない");
	assert_eq!(server.playlist_fetches(), 1);
	assert_eq!(refresher.calls(), 1);
	let requests = &server.requests()[mark..];
	assert_ne!(
		requests[0].path, "/playlist.m3u8",
		"最初の読み取りが取り直しを待った: {requests:?}"
	);
	let playlist_at = requests
		.iter()
		.position(|r| r.path == "/playlist.m3u8")
		.unwrap();
	assert!(playlist_at >= 1, "{requests:?}");
}

/// 先読みは期限前の一覧の取り直し (ワーカーの解決) を待たず、今の URL で取ること。
#[tokio::test]
async fn prefetch_does_not_wait_for_playlist_refresh() {
	let refresh_delay = Duration::from_secs(3);
	let (server, index) = fixture_index_expiring_in(Duration::from_secs(10)).await;
	let refresher = server.slow_fresh_refresher(refresh_delay);
	let began = Instant::now();
	// 見出しの後の中身を、先読みの結果も含めて読む
	let bytes =
		read_some(request_with_refresher(&server, &index, refresher.clone()).into_stream()).await;
	let elapsed = began.elapsed();
	assert_eq!(
		bytes[..],
		expected_virtual_bytes(&server, &index)[..bytes.len()]
	);
	assert_eq!(refresher.calls(), 1, "先読みで取り直しを始めていない");
	assert!(
		elapsed < refresh_delay / 2,
		"先読みが取り直しを待った: {elapsed:?}"
	);
}

/// 期限の余裕の内側でも、まだ期限を過ぎていない URL なら、読み手が待つ取得は取り直し (ワーカーの解決) を待たないこと。
#[tokio::test]
async fn blocking_read_inside_margin_does_not_wait_for_refresh() {
	let refresh_delay = Duration::from_secs(3);
	let (server, index) = fixture_index_expiring_in(Duration::from_secs(10)).await;
	let refresher = server.slow_fresh_refresher(refresh_delay);
	let mut stream = request_with_refresher(&server, &index, refresher.clone()).into_stream();
	let head_len = index.head().len() as u64;
	stream.seek(SeekFrom::Start(head_len)).await.unwrap();
	let began = Instant::now();
	let mut out = vec![0u8; 10];
	stream.read_exact(&mut out).await.unwrap();
	let elapsed = began.elapsed();
	assert!(
		elapsed < refresh_delay / 2,
		"読み取りが取り直しを待った: {elapsed:?}"
	);
	assert_eq!(
		out,
		expected_virtual_bytes(&server, &index)[head_len as usize..head_len as usize + 10]
	);
	// 半分まで読んでいないため先読みも始まっておらず、取り直しはまだ起きていない
	assert_eq!(refresher.calls(), 0);
	assert_eq!(server.playlist_fetches(), 0);
}

/// 期限を過ぎた URL なら、読み手が待つ取得の前に一覧を取り直し、新しい URL で取ること。
#[tokio::test]
async fn blocking_read_with_expired_urls_refreshes_first() {
	let (server, index) = fixture_index_expiring_in(Duration::ZERO).await;
	let refresher = server.fresh_refresher();
	let mut stream = request_with_refresher(&server, &index, refresher.clone()).into_stream();
	let head_len = index.head().len() as u64;
	let mark = server.requests().len();
	stream.seek(SeekFrom::Start(head_len)).await.unwrap();
	let mut out = vec![0u8; 10];
	stream.read_exact(&mut out).await.unwrap();
	assert_eq!(refresher.calls(), 1);
	let requests = &server.requests()[mark..];
	assert_eq!(requests[0].path, "/playlist.m3u8", "{requests:?}");
	assert_eq!(requests[1].path, server.segment_path(0), "{requests:?}");
}

/// 取り直した URL も 403 を返し続けるとき、取り直しの数は試行回数の内に収まり、入力を失敗させること。
#[tokio::test]
async fn refreshed_urls_still_forbidden_fails_after_bounded_refreshes() {
	let (server, index) = fixture_index().await;
	server.forbid_all_after(1);
	let mark = server.requests().len();
	let refresher = server.fresh_refresher();
	let failure = read_until_error(request_with_refresher(&server, &index, refresher.clone()))
		.await
		.expect("失敗が記録されていない");
	assert!(
		matches!(*failure, ChunkError::Forbidden),
		"想定外のエラー: {failure:?}"
	);
	let attempts = chunk_config().attempts as usize;
	// 最後の試行の 403 では取り直さない
	assert_eq!(refresher.calls() as usize, attempts - 1);
	assert_eq!(server.playlist_fetches(), attempts - 1);
	assert_eq!(server.segments_requested_since(mark).len(), attempts);
}

/// 断片の全長が目録と違えば失敗にすること (取り直しで中身が差し替わったときなど)。
#[tokio::test]
async fn changed_segment_length_fails_input() {
	let (server, index) = fixture_index().await;
	let path = server.segment_path(0).to_owned();
	let mut grown = server.file(&path).to_vec();
	grown.extend_from_slice(&[0; 10]);
	server.replace_file(&path, grown);
	let failure = read_until_error(request(&server, &index))
		.await
		.expect("失敗が記録されていない");
	assert!(
		matches!(
			*failure,
			ChunkError::SegmentLengthChanged { segment: 0, old, new } if new == old + 10
		),
		"想定外のエラー: {failure:?}"
	);
	// 恒久的な失敗のため再試行しない
	assert_eq!(server.request_count(&path), 2, "{:?}", server.requests());
}

/// 転送 (3xx) はたどらず、再試行もせずに失敗にすること。
#[tokio::test]
async fn redirect_is_permanent_failure() {
	let (server, index) = fixture_index().await;
	let mark = server.requests().len();
	server.redirect_segment(0, "http://127.0.0.1:1/elsewhere");
	let failure = read_until_error(request(&server, &index))
		.await
		.expect("失敗が記録されていない");
	assert!(
		matches!(*failure, ChunkError::Status(302)),
		"想定外のエラー: {failure:?}"
	);
	assert_eq!(server.requests().len() - mark, 1);
}

#[tokio::test]
async fn cancel_unblocks_reader_and_is_not_failure() {
	let (server, index) = fixture_index().await;
	server.set_delay(Duration::from_secs(30));
	let req = request(&server, &index);
	let cancel = req.cancel_handle();
	let failure = req.failure();
	let mut stream = req.into_stream();
	let head_len = index.head().len() as u64;
	let mark = server.requests().len();
	let reader = tokio::spawn(async move {
		stream.seek(SeekFrom::Start(head_len)).await?;
		let mut out = vec![0u8; 10];
		stream.read_exact(&mut out).await.map(|_| ())
	});
	let requested = wait_until(Duration::from_secs(3), || server.requests().len() > mark).await;
	assert!(requested, "取得が始まらない");
	let began = Instant::now();
	cancel.cancel();
	let result = tokio::time::timeout(Duration::from_secs(3), reader)
		.await
		.expect("取り消しても取得が終わらない")
		.unwrap();
	assert!(began.elapsed() < Duration::from_secs(1));
	let error = result.unwrap_err();
	assert!(
		matches!(chunk_error(&error), Some(ChunkError::Cancelled)),
		"想定外のエラー: {error:?}"
	);
	assert!(failure.get().is_none(), "取り消しを失敗として記録した");
	assert!(cancel.is_cancelled());
}

/// 一覧の取り直しの途中で取り消すと、読み手がすぐに解放され、失敗として記録しないこと。
#[tokio::test]
async fn cancel_during_playlist_refresh_unblocks_reader() {
	let (server, index) = fixture_index().await;
	server.forbid_after(1);
	server.set_playlist_delay(Duration::from_secs(30));
	let req = request_with_refresher(&server, &index, server.fresh_refresher());
	let cancel = req.cancel_handle();
	let failure = req.failure();
	let mut stream = req.into_stream();
	let head_len = index.head().len() as u64;
	let reader = tokio::spawn(async move {
		stream.seek(SeekFrom::Start(head_len)).await?;
		let mut out = vec![0u8; 10];
		stream.read_exact(&mut out).await.map(|_| ())
	});
	let refreshing = wait_until(Duration::from_secs(3), || server.playlist_fetches() > 0).await;
	assert!(refreshing, "一覧の取り直しが始まらない");
	let began = Instant::now();
	cancel.cancel();
	let result = tokio::time::timeout(Duration::from_secs(3), reader)
		.await
		.expect("取り消しても取り直しが終わらない")
		.unwrap();
	assert!(began.elapsed() < Duration::from_secs(1));
	let error = result.unwrap_err();
	assert!(
		matches!(chunk_error(&error), Some(ChunkError::Cancelled)),
		"想定外のエラー: {error:?}"
	);
	assert!(failure.get().is_none(), "取り消しを失敗として記録した");
}

/// 取り消した後も、見出しはメモリから読めること。中身は新しい取得を始めずに `Cancelled` で終わること。
#[tokio::test]
async fn read_after_cancel_does_not_fetch() {
	let (server, index) = fixture_index().await;
	let req = request(&server, &index);
	let cancel = req.cancel_handle();
	let mut stream = req.into_stream();
	cancel.cancel();
	let before = server.requests().len();
	let mut out = vec![0u8; 8];
	stream.read_exact(&mut out).await.unwrap();
	stream
		.seek(SeekFrom::Start(index.head().len() as u64))
		.await
		.unwrap();
	let error = stream.read_exact(&mut out).await.unwrap_err();
	assert!(matches!(chunk_error(&error), Some(ChunkError::Cancelled)));
	// 取得は読み取りの中でだけ始まるため、失敗した読み取りの直後に取得中が無ければ、後から取得しない
	assert_eq!(stream.in_flight(), None, "取り消した後に取得を始めた");
	assert_eq!(server.requests().len(), before, "取り消した後に取得した");
}

/// 本番の包み (`Compose::create_async`) で頭から読むと、目録の並びと同じバイト列になること。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compose_path_reads_whole_file() {
	let (server, index) = fixture_index().await;
	let mut req = request(&server, &index);
	let expected = expected_virtual_bytes(&server, &index);
	tokio::task::block_in_place(|| {
		let mut stream = Handle::current().block_on(req.create_async()).unwrap();
		assert!(stream.input.is_seekable());
		assert_eq!(stream.input.byte_len(), Some(index.total_len()));
		let mut out = Vec::new();
		stream.input.read_to_end(&mut out).unwrap();
		assert_eq!(out, expected);
	});
}

/// 本番の包みは読み取りの見張りで包まれ、取得の待ちの間は読み取り中と見えること。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compose_path_reports_stalled_read() {
	let (server, index) = fixture_index().await;
	let mut req = request(&server, &index);
	let activity = req.read_activity();
	let head_len = index.head().len() as u64;
	let mut stream = req.create_async().await.unwrap();
	server.set_delay(Duration::from_secs(1));
	let reader = std::thread::spawn(move || {
		stream.input.seek(SeekFrom::Start(head_len)).unwrap();
		let mut out = vec![0u8; 10];
		stream.input.read_exact(&mut out).map(|_| out)
	});
	let stalled = wait_until(Duration::from_secs(3), || {
		activity
			.reading_for()
			.is_some_and(|d| d >= Duration::from_millis(200))
	})
	.await;
	if !stalled {
		// 読み取りが待たずに終わった理由 (取得の失敗など) を出す。終わっていなければ待たずに失敗にする
		let outcome = if reader.is_finished() {
			format!("{:?}", reader.join())
		} else {
			"まだ読み取り中".to_owned()
		};
		panic!("取得の待ちが見張りに見えない: 読み取りの結果 {outcome}");
	}
	let out = tokio::task::spawn_blocking(move || reader.join().unwrap())
		.await
		.unwrap()
		.unwrap();
	let expected = expected_virtual_bytes(&server, &index);
	assert_eq!(out, expected[head_len as usize..head_len as usize + 10]);
	assert!(activity.reading_for().is_none());
}

/// HLS の失敗を包んだ入力のエラーは、文言が「HLS の取得に失敗しました: …」のままで、中の `HlsError` をたどれること。
///
/// - アクターは文言だけを見るため、包み方を変えても文言を変えない
#[test]
fn hls_error_wrapped_in_chunk_error_keeps_text_and_source() {
	let error = ChunkError::from(HlsError::HostNotAllowed);
	assert_eq!(
		error.to_string(),
		format!("HLS の取得に失敗しました: {}", HlsError::HostNotAllowed)
	);
	let ChunkError::Source(source) = &error else {
		panic!("Source に包まれていない: {error:?}");
	};
	assert_eq!(source.kind(), "HLS");
	assert_eq!(
		source.inner().downcast_ref::<HlsError>(),
		Some(&HlsError::HostNotAllowed)
	);
	let chained =
		std::error::Error::source(&error).and_then(|inner| inner.downcast_ref::<HlsError>());
	assert_eq!(chained, Some(&HlsError::HostNotAllowed));
}

/// 解いて持つ断片の数の上限 (今の断片と先読みした次の断片)。
const MAX_DECRYPTED: usize = 2;
/// 位置を指定して読む量。
const READ_AT_BYTES: usize = 2000;

/// 記録の `mark` 件目以後の、`path` への要求の数 (目録を作るときの要求を数えないため)。
fn requests_since(server: &hls_server::HlsServer, mark: usize, path: &str) -> usize {
	server.requests()[mark..]
		.iter()
		.filter(|r| r.path == path)
		.count()
}

/// `pos` へシークして `len` バイト読む。
async fn read_at(stream: &mut HlsStream, pos: u64, len: usize) -> Vec<u8> {
	stream.seek(SeekFrom::Start(pos)).await.unwrap();
	let mut out = vec![0u8; len];
	stream.read_exact(&mut out).await.unwrap();
	out
}

/// `pos` へシークして終わりまで読む。
async fn read_from(stream: &mut HlsStream, pos: u64) -> Vec<u8> {
	stream.seek(SeekFrom::Start(pos)).await.unwrap();
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	out
}

/// 暗号化した入力と暗号化しない入力で、同じ位置から読んだものが同じこと。`len` が None なら終わりまで読む。
async fn assert_same_at(fixture: &EncryptedFixture, pos: u64, len: Option<usize>) {
	let mut encrypted = encrypted_request(fixture, Arc::new(FailingRefresher)).into_stream();
	let mut plain = fixture.plain_request().into_stream();
	let (got, expected) = match len {
		Some(len) => (
			read_at(&mut encrypted, pos, len).await,
			read_at(&mut plain, pos, len).await,
		),
		None => (
			read_from(&mut encrypted, pos).await,
			read_from(&mut plain, pos).await,
		),
	};
	assert!(!got.is_empty());
	assert!(got == expected, "位置 {pos} の読み取りが違う");
}

#[tokio::test]
async fn encrypted_read_from_start() {
	let fixture = encrypted_fixture(&[]).await;
	let bytes =
		read_all(encrypted_request(&fixture, Arc::new(FailingRefresher)).into_stream()).await;
	assert_eq!(bytes.len() as u64, fixture.index.total_len());
	assert!(
		bytes == fixture.plain_bytes().await,
		"暗号化しない読み取りと違う"
	);
}

/// `moof` + `mdat` の組が 2 つある断片を、組の中身をつないだものとして読めること。
///
/// - 最後の断片と途中の断片を 2 組にする。頭からの読み取り、2 つ目の組の中へのシーク、組の境目をまたぐ読み取り
#[tokio::test]
async fn encrypted_multi_pair_segments_are_joined() {
	let names = segment_names();
	let last = names.last().unwrap().clone();
	let middle = names[5].clone();
	let overrides = [
		(
			last.as_str(),
			doubled_fragment(&fixture_file(&last), &fixture_file(&names[0])),
		),
		(
			middle.as_str(),
			doubled_fragment(&fixture_file(&middle), &fixture_file(&names[1])),
		),
	];
	let fixture = encrypted_only_fixture(&overrides).await;
	let index = &fixture.index;
	for i in [5, names.len() - 1] {
		assert_eq!(index.segments()[i].parts().len(), 2, "断片 {i} の組の数");
	}
	// 期待値は目録を使わず、元の断片をそれぞれ読んで中身をつなぐ
	let sources: Vec<Vec<String>> = names
		.iter()
		.enumerate()
		.map(|(i, name)| match i {
			5 => vec![name.clone(), names[1].clone()],
			_ if i == names.len() - 1 => vec![name.clone(), names[0].clone()],
			_ => vec![name.clone()],
		})
		.collect();
	let expected = expected_from_sources(index, &sources);
	assert_eq!(expected.len() as u64, index.total_len());
	let bytes =
		read_all(encrypted_request(&fixture, Arc::new(FailingRefresher)).into_stream()).await;
	assert!(bytes == expected, "組をつないだ中身と違う");
	for i in [5, names.len() - 1] {
		let segment = &index.segments()[i];
		let first_len = segment.parts()[0].len;
		// 2 つ目の組の中と、組の境目をまたぐ位置
		for pos in [
			segment.virtual_offset() + first_len + 7,
			segment.virtual_offset() + first_len - 5,
		] {
			let mut stream = encrypted_request(&fixture, Arc::new(FailingRefresher)).into_stream();
			let got = read_at(&mut stream, pos, 64).await;
			assert!(
				got == expected[pos as usize..pos as usize + 64],
				"位置 {pos} の読み取りが違う"
			);
		}
	}
}

/// 組が 2 つの断片を含む仮想のファイルを symphonia が最後まで読め、パケットの数がサンプルの数と一致すること。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encrypted_multi_pair_segments_decode_to_the_end() {
	let names = segment_names();
	let last = names.last().unwrap().clone();
	let overrides = [(
		last.as_str(),
		doubled_fragment(&fixture_file(&last), &fixture_file(&names[0])),
	)];
	let fixture = encrypted_only_fixture(&overrides).await;
	let plain_packets = tokio::task::block_in_place(|| {
		let (mut format, _) =
			open_with_symphonia(fixture.plain_request(), fixture.plain_index.total_len());
		std::iter::from_fn(|| format.next_packet().ok().flatten()).count()
	});
	let total = fixture.index.total_len();
	let packets = tokio::task::block_in_place(|| {
		let (mut format, _) = open_with_symphonia(
			encrypted_request(&fixture, Arc::new(FailingRefresher)),
			total,
		);
		std::iter::from_fn(|| format.next_packet().ok().flatten()).count()
	});
	let extra = parse_fragment(
		&fixture_file(&names[0]),
		&parse_init(&fixture_file("init.mp4")).unwrap(),
	)
	.unwrap()
	.sample_sizes
	.len();
	assert_eq!(packets, plain_packets + extra);
}

#[tokio::test]
async fn encrypted_seek_inside_segment() {
	let fixture = encrypted_fixture(&[]).await;
	for i in [0, 5, 14] {
		let segment = &fixture.index.segments()[i];
		let pos = segment.virtual_offset() + segment.payload_len() / 2 + 3;
		assert_same_at(&fixture, pos, Some(READ_AT_BYTES)).await;
	}
}

#[tokio::test]
async fn encrypted_seek_segment_boundary() {
	let fixture = encrypted_fixture(&[]).await;
	let head_len = fixture.index.head().len() as u64;
	// 見出しと中身の境目、中身の先頭
	assert_same_at(&fixture, head_len - 3, Some(READ_AT_BYTES)).await;
	assert_same_at(&fixture, head_len, Some(READ_AT_BYTES)).await;
	for i in [1, 6, 15] {
		let offset = fixture.index.segments()[i].virtual_offset();
		// 前の断片の終わりから次の断片へまたぐ読み取りと、断片の先頭ちょうど
		assert_same_at(&fixture, offset - 5, Some(10)).await;
		assert_same_at(&fixture, offset, Some(100)).await;
	}
}

#[tokio::test]
async fn encrypted_seek_last_segment_full_padding() {
	let last = segment_names().pop().unwrap();
	let padded = pad_fragment_to_block(&fixture_file(&last));
	let fixture = encrypted_fixture(&[(last.as_str(), padded.clone())]).await;
	let last_index = fixture.index.segments().len() - 1;
	let cipher_len = fixture
		.server
		.file(fixture.server.segment_path(last_index))
		.len();
	// 平文が 16 の倍数のため、埋め草は 16 バイトちょうど
	assert_eq!(cipher_len, padded.len() + BLOCK);
	let segment = &fixture.index.segments()[last_index];
	assert_eq!(segment.file_len(), cipher_len as u64);
	assert_same_at(&fixture, segment.virtual_offset(), None).await;
	assert_same_at(
		&fixture,
		segment.virtual_offset() + segment.payload_len() / 2,
		None,
	)
	.await;
	assert_same_at(&fixture, fixture.index.total_len() - 1, None).await;
}

#[tokio::test]
async fn encrypted_whole_segment_fetch() {
	let fixture = encrypted_fixture(&[]).await;
	let server = &fixture.server;
	let mark = server.requests().len();
	let mut stream = encrypted_request(&fixture, Arc::new(FailingRefresher)).into_stream();
	let mut out = Vec::new();
	let mut buf = vec![0u8; 1024];
	loop {
		let n = stream.read(&mut buf).await.unwrap();
		if n == 0 {
			break;
		}
		out.extend_from_slice(&buf[..n]);
		assert!(stream.decrypted_segments().len() <= MAX_DECRYPTED);
	}
	assert!(
		out == fixture.plain_bytes().await,
		"暗号化しない読み取りと違う"
	);
	let requests = server.requests()[mark..].to_vec();
	let segment_requests: Vec<_> = requests
		.iter()
		.filter(|r| r.path.ends_with(".m4s"))
		.collect();
	// 断片ごとに Range を付けずに 1 回だけ取る (同じ断片の続きの読み取りでは要求しない)
	assert_eq!(
		segment_requests.len(),
		server.segment_count(),
		"{requests:?}"
	);
	assert!(
		segment_requests.iter().all(|r| r.range.is_none()),
		"{requests:?}"
	);
	for i in 0..server.segment_count() {
		assert_eq!(
			requests_since(server, mark, server.segment_path(i)),
			1,
			"断片 {i}"
		);
	}
	// 今の断片の中へ戻っても要求しない
	let last = server.segment_count() - 1;
	let last_offset = fixture.index.segments()[last].virtual_offset();
	read_at(&mut stream, last_offset, 10).await;
	assert_eq!(requests_since(server, mark, server.segment_path(last)), 1);
	// 持つのは 2 つまでのため、先頭の断片は取り直す
	let first_offset = fixture.index.segments()[0].virtual_offset();
	read_at(&mut stream, first_offset, 10).await;
	assert_eq!(requests_since(server, mark, server.segment_path(0)), 2);
	let held = stream.decrypted_segments();
	assert!(held.len() <= MAX_DECRYPTED, "{held:?}");
	assert!(held.contains(&0), "{held:?}");
	// 最後の断片はまだ持っているため、読み手のバッファが別の断片でも要求しない
	assert!(held.contains(&last), "{held:?}");
	assert!(!held.contains(&(last - 1)), "{held:?}");
	read_at(&mut stream, last_offset + 20, 10).await;
	assert_eq!(requests_since(server, mark, server.segment_path(last)), 1);
}

#[tokio::test]
async fn encrypted_segment_size_changed() {
	// 暗号文の大きさが目録と違う
	let fixture = encrypted_fixture(&[]).await;
	let path = fixture.server.segment_path(0).to_owned();
	let mut grown = fixture.server.file(&path).to_vec();
	grown.extend_from_slice(&[0; BLOCK]);
	fixture.server.replace_file(&path, grown);
	let mark = fixture.server.requests().len();
	let failure = read_until_error(encrypted_request(&fixture, Arc::new(FailingRefresher)))
		.await
		.expect("失敗が記録されていない");
	assert!(
		matches!(
			*failure,
			ChunkError::SegmentLengthChanged { segment: 0, old, new } if new == old + BLOCK as u64
		),
		"想定外のエラー: {failure:?}"
	);
	// 恒久的な失敗のため再試行しない
	assert_eq!(requests_since(&fixture.server, mark, &path), 1);
	// 暗号文の大きさは同じで、解いた中身の大きさが目録と違う
	let fixture = encrypted_fixture(&[]).await;
	let name = segment_names().remove(0);
	let mut longer = fixture_file(&name);
	longer.push(0);
	let changed = encrypt(&longer, TEST_KEY, TEST_IV);
	let path = fixture.server.segment_path(0).to_owned();
	assert_eq!(changed.len(), fixture.server.file(&path).len());
	fixture.server.replace_file(&path, changed);
	let failure = read_until_error(encrypted_request(&fixture, Arc::new(FailingRefresher)))
		.await
		.expect("失敗が記録されていない");
	assert!(
		matches!(
			*failure,
			ChunkError::SegmentLengthChanged { segment: 0, old, new } if new == old + 1
		),
		"想定外のエラー: {failure:?}"
	);
}

#[tokio::test]
async fn encrypted_segment_sends_cookie() {
	let fixture = encrypted_fixture(&[]).await;
	let server = &fixture.server;
	for i in 0..server.segment_count() {
		server.require_cookie(server.segment_path(i), TEST_COOKIE);
	}
	let mark = server.requests().len();
	let bytes =
		read_all(encrypted_request(&fixture, Arc::new(FailingRefresher)).into_stream()).await;
	assert!(
		bytes == fixture.plain_bytes().await,
		"暗号化しない読み取りと違う"
	);
	let segments: Vec<_> = server.requests()[mark..]
		.iter()
		.filter(|r| r.path.ends_with(".m4s"))
		.cloned()
		.collect();
	assert_eq!(segments.len(), server.segment_count());
	assert!(segments
		.iter()
		.all(|r| r.cookie.as_deref() == Some(TEST_COOKIE)));
}

#[tokio::test]
async fn encrypted_segment_full_200() {
	let fixture = encrypted_fixture(&[]).await;
	fixture.server.ignore_segment_ranges();
	let bytes =
		read_all(encrypted_request(&fixture, Arc::new(FailingRefresher)).into_stream()).await;
	assert!(
		bytes == fixture.plain_bytes().await,
		"暗号化しない読み取りと違う"
	);
}

#[tokio::test]
async fn encrypted_segment_chunked_no_length() {
	// so の動画の配信元: 断片を Content-Length の無い chunked の 200 で返す。読んだ本文の大きさを目録と比べて受ける
	let fixture = encrypted_fixture(&[]).await;
	fixture.server.ignore_segment_ranges_chunked();
	let bytes =
		read_all(encrypted_request(&fixture, Arc::new(FailingRefresher)).into_stream()).await;
	assert!(
		bytes == fixture.plain_bytes().await,
		"暗号化しない読み取りと違う"
	);
}

#[tokio::test]
async fn encrypted_refresh_replaces_key() {
	let fixture = encrypted_fixture(&[]).await;
	switch_to_fresh_key(&fixture, 3);
	let refresher = fixture.server.fresh_refresher_with_cookie(FRESH_COOKIE);
	let req = encrypted_request(&fixture, refresher.clone());
	let failure = req.failure();
	let bytes = read_all(req.into_stream()).await;
	assert!(failure.get().is_none(), "{:?}", failure.get());
	assert!(
		bytes == fixture.plain_bytes().await,
		"暗号化しない読み取りと違う"
	);
	assert_eq!(refresher.calls(), 1);
	assert_eq!(fixture.server.playlist_fetches(), 1);
	// 新しい鍵は 1 回だけ取る
	assert_eq!(fixture.server.request_count(FRESH_KEY_PATH), 1);
}

#[tokio::test]
async fn encrypted_refresh_without_cookie_fails() {
	let fixture = encrypted_fixture(&[]).await;
	switch_to_fresh_key(&fixture, 3);
	let mark = fixture.server.requests().len();
	let refresher = fixture.server.fresh_refresher();
	let failure = read_until_error(encrypted_request(&fixture, refresher.clone()))
		.await
		.expect("失敗が記録されていない");
	assert!(
		matches!(
			*failure,
			ChunkError::Refresh(ResolveError::Worker {
				code: ResolveErrorCode::Internal,
				..
			})
		),
		"想定外のエラー: {failure:?}"
	);
	assert_eq!(refresher.calls(), 1, "再試行している");
	// Cookie なしでは一覧も鍵も要求しない
	assert_eq!(requests_since(&fixture.server, mark, PLAYLIST_PATH), 0);
	assert_eq!(requests_since(&fixture.server, mark, FRESH_KEY_PATH), 0);
}

#[tokio::test]
async fn encrypted_refresh_sends_cookie() {
	let fixture = encrypted_fixture(&[]).await;
	switch_to_fresh_key(&fixture, 3);
	let mark = fixture.server.requests().len();
	let refresher = fixture.server.fresh_refresher_with_cookie(FRESH_COOKIE);
	let bytes = read_all(encrypted_request(&fixture, refresher).into_stream()).await;
	assert!(
		bytes == fixture.plain_bytes().await,
		"暗号化しない読み取りと違う"
	);
	let requests = fixture.server.requests()[mark..].to_vec();
	let playlist_at = requests
		.iter()
		.position(|r| r.path == PLAYLIST_PATH)
		.expect("一覧を取り直していない");
	let key = requests
		.iter()
		.find(|r| r.path == FRESH_KEY_PATH)
		.expect("新しい鍵を取っていない");
	assert_eq!(requests[playlist_at].cookie.as_deref(), Some(FRESH_COOKIE));
	assert_eq!(key.cookie.as_deref(), Some(FRESH_COOKIE));
	// 取り直しの前の断片の要求は最初の Cookie、後は取り直しの Cookie
	assert!(requests[..playlist_at]
		.iter()
		.filter(|r| r.path.ends_with(".m4s"))
		.all(|r| r.cookie.as_deref() == Some(TEST_COOKIE)));
	let after: Vec<_> = requests[playlist_at..]
		.iter()
		.filter(|r| r.path.ends_with(".m4s"))
		.collect();
	assert!(!after.is_empty());
	assert!(after
		.iter()
		.all(|r| r.cookie.as_deref() == Some(FRESH_COOKIE)));
}
