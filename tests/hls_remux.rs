//! MP4 の箱の読み取り (`parse_init`・`parse_fragment`) と組み直し (`remux_head`) の試験。
//!
//! - 箱は `support/fmp4.rs` で合成する (ffmpeg の試験の断片では作れない版や形を並べるため)
//! - 外部のネットワークもファイルも使わない

#[path = "support/fmp4.rs"]
mod fmp4;

use fmp4::{
	find_box, find_box_range, fragment, init, moof_len, payload, payload_offset, read_u32,
	read_u64, FragmentSpec, InitSpec, BOX_HEADER_LEN, LARGE_BOX_HEADER_LEN, MDHD_LANGUAGE,
	MOVIE_TIMESCALE, TRACK_ID,
};
use watapachi_bot::audio::hls::{
	parse_fragment, parse_fragment_parts, parse_init, remux_head, FragmentError, HlsError,
	InitInfo, PayloadPart,
};

/// 試験の `mdhd` の時間の単位。
const TIMESCALE: u32 = 48_000;
/// 版 1 の `tfdt` に書く、32 ビットに収まらない時刻。
const LARGE_DECODE_TIME: u64 = u32::MAX as u64 + 1;
/// 版 0 の `tfdt` に書く時刻。
const SMALL_DECODE_TIME: u64 = 1234;
/// 組み直した `stbl` の中の箱へのたどり方の頭。
const STBL_PATH: [&[u8; 4]; 5] = [b"moov", b"trak", b"mdia", b"minf", b"stbl"];

/// 受け付けられる形の初期化の断片を読む。
fn audio_init() -> InitInfo {
	parse_init(&init(&InitSpec::audio(TIMESCALE))).unwrap()
}

/// `count` 個のサンプルの大きさ。`seed` ごとに並びを変え、どれも 1 以上にする。
fn sizes(count: usize, seed: u32) -> Vec<u32> {
	(0..count as u32)
		.map(|i| 100 + (i * 37 + seed * 11) % 300)
		.collect()
}

/// `tfhd` の既定の長さ。`durations` の値と違う値にして、断片の境目で連長が分かれるようにする。
const DEFAULT_DURATION: u32 = 512;

/// `count` 個のサンプルの長さ。3 個でも値が変わるよう、奇数番目だけ短くする。
fn durations(count: usize) -> Vec<u32> {
	(0..count)
		.map(|i| if i % 2 == 1 { 960 } else { 1024 })
		.collect()
}

/// 長さの並びを (サンプル数, 長さ) の連長にまとめる。
fn run_length(values: &[u32]) -> Vec<(u32, u32)> {
	let mut runs: Vec<(u32, u32)> = Vec::new();
	for &value in values {
		match runs.last_mut() {
			Some((count, last)) if *last == value => *count += 1,
			_ => runs.push((1, value)),
		}
	}
	runs
}

/// 組み直した `stbl` の中の `kind` の箱の中身を返す。
fn stbl_child<'a>(head: &'a [u8], kind: &[u8; 4]) -> Option<&'a [u8]> {
	let mut path = STBL_PATH.to_vec();
	path.push(kind);
	find_box(head, &path)
}

#[test]
fn parse_fragment_matches_built_values() {
	// tfdt の版 0/1 × trun の長さの有無 × サンプル 1/50 のすべてで、読んだ表と中身の位置が組んだ値と一致する
	let init = audio_init();
	for tfdt_version in [0u8, 1] {
		for with_durations in [false, true] {
			for count in [1usize, 50] {
				let label = format!("tfdt 版 {tfdt_version}、長さ {with_durations}、{count} 件");
				let mut spec = FragmentSpec {
					tfdt_version,
					base_decode_time: if tfdt_version == 0 {
						SMALL_DECODE_TIME
					} else {
						LARGE_DECODE_TIME
					},
					..FragmentSpec::new(sizes(count, 0), with_durations.then(|| durations(count)))
				};
				// tfdt の版で moof の大きさが変わるため、data_offset を合わせ直す
				spec.data_offset = payload_offset(&spec);
				let bytes = fragment(&spec);
				let info = parse_fragment(&bytes, &init)
					.unwrap_or_else(|error| panic!("{label}: {error:?}"));
				let start = payload_offset(&spec) as u64;
				let len: u64 = spec.sizes.iter().map(|&s| u64::from(s)).sum();
				assert_eq!(info.sample_sizes, spec.sizes, "{label}");
				assert_eq!(info.sample_durations, spec.expected_durations(), "{label}");
				assert_eq!(info.payload_start, start, "{label}");
				assert_eq!(info.payload_len, len, "{label}");
				assert_eq!(info.parts, vec![PayloadPart { start, len }], "{label}");
				assert_eq!(
					&bytes[start as usize..(start + len) as usize],
					payload(&spec).as_slice(),
					"{label}"
				);
				// mdat の見出しまでの先頭だけでも、全体を読んだときと同じ結果になる
				assert_eq!(
					parse_fragment(&bytes[..start as usize], &init).unwrap(),
					info,
					"{label}"
				);
				// 組が 1 つの全体は parse_fragment_parts でも同じ
				assert_eq!(
					parse_fragment_parts(&bytes, &init).unwrap(),
					info,
					"{label}"
				);
			}
		}
	}
}

#[test]
fn parse_init_handles_mdhd_versions() {
	// mdhd の版 0 (32 ビットの時刻) と版 1 (64 ビットの時刻) のどちらでも timescale を読む
	for (version, timescale) in [(0u8, 44_100u32), (1, 48_000)] {
		let info = parse_init(&init(&InitSpec {
			mdhd_version: version,
			..InitSpec::audio(timescale)
		}))
		.unwrap();
		assert_eq!(info.media_timescale(), timescale, "版 {version}");
		assert_eq!(info.track_id(), TRACK_ID, "版 {version}");
	}
}

#[test]
fn parse_init_rejects_bad_shapes() {
	// 音声でないトラック、trex の無い mvex、timescale 0 (mdhd の両方の版) は断る
	let cases = [
		(
			"映像のトラック",
			InitSpec {
				handler: *b"vide",
				..InitSpec::audio(TIMESCALE)
			},
			"track is not audio",
		),
		(
			"trex が無い",
			InitSpec {
				has_trex: false,
				..InitSpec::audio(TIMESCALE)
			},
			"no trex for the track",
		),
		("timescale 0 (版 0)", InitSpec::audio(0), "timescale is 0"),
		(
			"timescale 0 (版 1)",
			InitSpec {
				mdhd_version: 1,
				..InitSpec::audio(0)
			},
			"timescale is 0",
		),
	];
	for (label, spec, reason) in cases {
		assert_eq!(
			parse_init(&init(&spec)).unwrap_err(),
			HlsError::UnexpectedShape(reason),
			"{label}"
		);
	}
}

#[test]
fn parse_fragment_rejects_bad_shapes() {
	// 想定の形から外れた断片は Unexpected で断り、途中で切れた先頭は NeedMore で続きを求める
	let init = audio_init();
	let good = FragmentSpec::new(sizes(5, 0), None);
	let good_bytes = fragment(&good);
	let trun = find_box_range(&good_bytes, &[b"moof", b"traf", b"trun"]).unwrap();
	// trun の中身: 版と旗 (4)、sample_count (4)、data_offset (4)、表
	let trun_box_start = trun.start - BOX_HEADER_LEN;
	let count_at = trun.start + 4;

	let mut table_short = good_bytes.clone();
	table_short[count_at..count_at + 4].copy_from_slice(&6u32.to_be_bytes());
	let mut trun_overflows_traf = good_bytes.clone();
	let trun_size = read_u32(&good_bytes, trun_box_start);
	trun_overflows_traf[trun_box_start..trun_box_start + 4]
		.copy_from_slice(&(trun_size + 4).to_be_bytes());
	let with_top_box = |size: u32| {
		let mut bytes = size.to_be_bytes().to_vec();
		bytes.extend_from_slice(b"styp");
		bytes.extend_from_slice(&good_bytes);
		bytes
	};

	let cases: Vec<(&str, Vec<u8>, FragmentError)> = vec![
		(
			"サンプル 0 件",
			fragment(&FragmentSpec::new(vec![], None)),
			FragmentError::Unexpected("trun has no samples"),
		),
		(
			"負の data_offset",
			fragment(&FragmentSpec {
				data_offset: -(BOX_HEADER_LEN as i32),
				..good.clone()
			}),
			FragmentError::Unexpected("negative data_offset"),
		),
		(
			"mdat の中身の先頭からずれた data_offset",
			fragment(&FragmentSpec {
				data_offset: good.data_offset + 1,
				..good.clone()
			}),
			FragmentError::Unexpected("samples do not match mdat"),
		),
		(
			"大きさ 0 の箱",
			with_top_box(0),
			FragmentError::Unexpected("box size 0 is not supported"),
		),
		(
			"見出しより小さい箱",
			with_top_box(4),
			FragmentError::Unexpected("box smaller than its header"),
		),
		(
			"sample_count が表より多い trun",
			table_short,
			FragmentError::Unexpected("trun sample table truncated"),
		),
		(
			"traf からはみ出す trun",
			trun_overflows_traf,
			FragmentError::Unexpected("truncated box"),
		),
		(
			"trun の途中で切れた先頭",
			good_bytes[..count_at + 2].to_vec(),
			FragmentError::NeedMore(moof_len(&good)),
		),
		(
			"mdat の見出しの途中で切れた先頭",
			good_bytes[..moof_len(&good) + BOX_HEADER_LEN - 1].to_vec(),
			FragmentError::NeedMore(moof_len(&good) + BOX_HEADER_LEN),
		),
	];
	for (label, bytes, expected) in cases {
		assert_eq!(
			parse_fragment(&bytes, &init).unwrap_err(),
			expected,
			"{label}"
		);
	}
	// 全体を読む parse_fragment_parts は、切れ目を続きの要求でなく形の外れとして断る
	assert_eq!(
		parse_fragment_parts(&good_bytes[..count_at + 2], &init).unwrap_err(),
		FragmentError::Unexpected("truncated fragment")
	);
}

#[test]
fn remux_head_tables_match_fragments() {
	// サンプル 3 件と 5 件が交互の断片 4 つを組み直し、出力の表を読み戻して断片の値と照合する
	// (mdhd の版 0/1 の両方の初期化で、組み直した時刻の見出しは版 1 で書く)
	for mdhd_version in [0u8, 1] {
		let init_spec = InitSpec {
			mdhd_version,
			..InitSpec::audio(TIMESCALE)
		};
		let init_info = parse_init(&init(&init_spec)).unwrap();
		let specs: Vec<FragmentSpec> = [3usize, 5, 3, 5]
			.iter()
			.enumerate()
			.map(|(index, &count)| {
				// 長さは断片ごとに trun に書くものと tfhd の既定値を交互にする
				let with_durations = index % 2 == 0;
				FragmentSpec {
					default_duration: DEFAULT_DURATION,
					..FragmentSpec::new(
						sizes(count, index as u32),
						with_durations.then(|| durations(count)),
					)
				}
			})
			.collect();
		let files: Vec<Vec<u8>> = specs.iter().map(fragment).collect();
		let infos: Vec<_> = files
			.iter()
			.map(|file| parse_fragment(file, &init_info).unwrap())
			.collect();
		let head = remux_head(&init_info, &infos).unwrap();
		let label = format!("mdhd 版 {mdhd_version}");

		let all_sizes: Vec<u32> = specs.iter().flat_map(|s| s.sizes.clone()).collect();
		let all_durations: Vec<u32> = specs.iter().flat_map(|s| s.expected_durations()).collect();
		let media_duration: u64 = all_durations.iter().map(|&d| u64::from(d)).sum();

		// stsz: 版と旗 (4)、sample_size (4)、sample_count (4)、大きさの並び
		let stsz = stbl_child(&head, b"stsz").unwrap();
		assert_eq!(read_u32(stsz, 4), 0, "{label}: 大きさはサンプルごと");
		assert_eq!(read_u32(stsz, 8) as usize, all_sizes.len(), "{label}");
		let read_sizes: Vec<u32> = (0..all_sizes.len())
			.map(|i| read_u32(stsz, 12 + i * 4))
			.collect();
		assert_eq!(read_sizes, all_sizes, "{label}");
		assert_eq!(stsz.len(), 12 + all_sizes.len() * 4, "{label}");

		// stts: 版と旗 (4)、項目の数 (4)、(サンプル数, 長さ) の並び。展開すると全サンプルの長さ
		let stts = stbl_child(&head, b"stts").unwrap();
		let run_count = read_u32(stts, 4) as usize;
		let runs: Vec<(u32, u32)> = (0..run_count)
			.map(|i| (read_u32(stts, 8 + i * 8), read_u32(stts, 12 + i * 8)))
			.collect();
		// 長さは [1024, 960, 1024] と [512 × 5] が交互に並ぶので、連長は 8 項目になる
		let expected_runs = vec![
			(1, 1024),
			(1, 960),
			(1, 1024),
			(5, DEFAULT_DURATION),
			(1, 1024),
			(1, 960),
			(1, 1024),
			(5, DEFAULT_DURATION),
		];
		assert_eq!(runs, expected_runs, "{label}");
		assert_eq!(runs, run_length(&all_durations), "{label}");
		assert_eq!(stts.len(), 8 + run_count * 8, "{label}");

		// stsc: サンプル数が断片ごとに変わるため、断片の数だけ (最初のチャンク, サンプル数, 1) が並ぶ
		let stsc = stbl_child(&head, b"stsc").unwrap();
		assert_eq!(read_u32(stsc, 4), 4, "{label}");
		for (index, spec) in specs.iter().enumerate() {
			let at = 8 + index * 12;
			assert_eq!(read_u32(stsc, at), index as u32 + 1, "{label}");
			assert_eq!(read_u32(stsc, at + 4) as usize, spec.sizes.len(), "{label}");
			assert_eq!(read_u32(stsc, at + 8), 1, "{label}");
		}

		// chunk offset は co64 だけで、断片の数の項目を持つ。stco は置かない
		assert!(stbl_child(&head, b"stco").is_none(), "{label}");
		let co64 = stbl_child(&head, b"co64").unwrap();
		assert_eq!(read_u32(co64, 4) as usize, specs.len(), "{label}");
		assert_eq!(co64.len(), 8 + specs.len() * 8, "{label}");

		// 出力の後ろに各断片の中身を並べた仮想のファイルで、co64 の位置に各断片の中身がある
		let mut virtual_file = head.to_vec();
		for (file, info) in files.iter().zip(&infos) {
			let start = info.payload_start as usize;
			virtual_file.extend_from_slice(&file[start..start + info.payload_len as usize]);
		}
		for (index, spec) in specs.iter().enumerate() {
			let at = read_u64(co64, 8 + index * 8) as usize;
			let expected = payload(spec);
			assert_eq!(
				&virtual_file[at..at + expected.len()],
				expected.as_slice(),
				"{label}: 断片 {index}"
			);
		}

		// 最後は 64 ビットの大きさの mdat の見出しで、大きさは見出し + 中身の合計
		let mdat_at = head.len() - LARGE_BOX_HEADER_LEN;
		assert_eq!(read_u32(&head, mdat_at), 1, "{label}");
		assert_eq!(&head[mdat_at + 4..mdat_at + 8], b"mdat", "{label}");
		let payload_total: u64 = infos.iter().map(|i| i.payload_len).sum();
		assert_eq!(
			read_u64(&head, mdat_at + 8),
			LARGE_BOX_HEADER_LEN as u64 + payload_total,
			"{label}"
		);
		assert_eq!(virtual_file.len() as u64, head.len() as u64 + payload_total);

		// 時刻の見出しは版 1: 作成 (8)、変更 (8)、32 ビットの欄 (4)、[予約 (tkhd だけ 4)]、長さ (8)、残り
		let movie_duration = media_duration * u64::from(MOVIE_TIMESCALE) / u64::from(TIMESCALE);
		let mdhd = find_box(&head, &[b"moov", b"trak", b"mdia", b"mdhd"]).unwrap();
		assert_eq!(mdhd[0], 1, "{label}");
		assert_eq!(read_u32(mdhd, 20), TIMESCALE, "{label}");
		assert_eq!(read_u64(mdhd, 24), media_duration, "{label}");
		assert_eq!(
			u16::from_be_bytes([mdhd[32], mdhd[33]]),
			MDHD_LANGUAGE,
			"{label}: 言語の欄が写る"
		);
		let mvhd = find_box(&head, &[b"moov", b"mvhd"]).unwrap();
		assert_eq!(mvhd[0], 1, "{label}");
		assert_eq!(read_u32(mvhd, 20), MOVIE_TIMESCALE, "{label}");
		assert_eq!(read_u64(mvhd, 24), movie_duration, "{label}");
		let tkhd = find_box(&head, &[b"moov", b"trak", b"tkhd"]).unwrap();
		assert_eq!(tkhd[0], 1, "{label}");
		assert_eq!(read_u32(tkhd, 20), TRACK_ID, "{label}");
		assert_eq!(read_u64(tkhd, 28), movie_duration, "{label}");
		// mvex は外す
		assert!(find_box(&head, &[b"moov", b"mvex"]).is_none(), "{label}");
	}
}
