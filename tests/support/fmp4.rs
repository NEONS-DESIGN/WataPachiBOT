//! 試験用の合成の断片化した MP4 (fMP4) を組む。
//!
//! - `init` が初期化の断片 (`ftyp` + `moov`)、`fragment` が断片 1 つ (`moof` + `mdat`) を作る
//! - トラックは音声 1 つ (番号 `TRACK_ID`) だけ。`stsd` は項目を持たない (復号はしない)
//! - 箱の大きさはすべて 32 ビットで書く
//! - `find_box` は箱の入れ子をたどって中身を返す (組み直しの出力の読み戻しに使う)
//! - ほかの試験の補助にも本体のクレートにも頼らない (ベンチからも `#[path]` で読む)
//!
//! 呼び出し方:
//! ```ignore
//! #[path = "support/fmp4.rs"]
//! mod fmp4;
//! let init = fmp4::init(&fmp4::InitSpec::audio(48_000));
//! let fragment = fmp4::fragment(&fmp4::FragmentSpec::new(vec![100, 200], None));
//! let stsz = fmp4::find_box(&head, &[b"moov", b"trak", b"mdia", b"minf", b"stbl", b"stsz"]);
//! ```

#![allow(dead_code)]

use std::ops::Range;

/// トラックの番号 (`tkhd`・`trex`・`tfhd`)。
pub const TRACK_ID: u32 = 1;
/// `mvhd` の時間の単位 (1 秒あたりの数)。`mdhd` と分け、組み直しの換算を確かめられるようにする
pub const MOVIE_TIMESCALE: u32 = 1000;
/// `FragmentSpec::new` の既定のサンプルの長さ (AAC の 1 フレーム)。
pub const DEFAULT_SAMPLE_DURATION: u32 = 1024;
/// 箱の見出しの大きさ (32 ビットの大きさ + 種類)。
pub const BOX_HEADER_LEN: usize = 8;
/// 64 ビットの大きさを持つ箱の見出しの大きさ。
pub const LARGE_BOX_HEADER_LEN: usize = 16;
/// `mdhd` に書く言語 (ISO 639-2 の `und` を 5 ビットずつ詰めたもの)。組み直しで写されるかを確かめる
pub const MDHD_LANGUAGE: u16 = 0x55C4;

/// 大きさの欄がこの値なら、種類の後ろに 64 ビットの大きさが続く
const SIZE_IS_LARGE: u32 = 1;
/// 大きさの欄がこの値なら、箱はデータの終わりまで続く
const SIZE_TO_END: u32 = 0;
/// 版と旗の欄の版の位置 (ビット)
const VERSION_SHIFT: u32 = 24;
/// サンプルの中身を埋める値の周期 (素数にして、大きさの並びと周期がそろわないようにする)
const FILL_PERIOD: usize = 251;
/// 固定小数点 16.16 の 1.0 (`mvhd` の再生の速さ)
const FIXED_16_16_ONE: u32 = 0x0001_0000;
/// 固定小数点 8.8 の 1.0 (`mvhd`・`tkhd` の音量)
const FIXED_8_8_ONE: u16 = 0x0100;
/// 単位行列 (`mvhd`・`tkhd`)。16.16 が 6 つと 2.30 が 3 つ
const UNITY_MATRIX: [u32; 9] = [0x0001_0000, 0, 0, 0, 0x0001_0000, 0, 0, 0, 0x4000_0000];
/// `tkhd` の旗: 有効、映像や音声として使う
const TKHD_ENABLED_IN_MOVIE: u32 = 0x00_0003;
/// `dref` の `url ` の旗: 中身は同じファイルにある
const DREF_SELF_CONTAINED: u32 = 0x00_0001;
/// `tfhd` の旗: default_sample_duration がある
const TFHD_DEFAULT_DURATION: u32 = 0x00_0008;
/// `tfhd` の旗: 中身の位置の起点は `moof`
const TFHD_DEFAULT_BASE_IS_MOOF: u32 = 0x02_0000;
/// `trun` の旗: data_offset がある
const TRUN_DATA_OFFSET: u32 = 0x00_0001;
/// `trun` の旗: サンプルごとの長さがある
const TRUN_SAMPLE_DURATION: u32 = 0x00_0100;
/// `trun` の旗: サンプルごとの大きさがある
const TRUN_SAMPLE_SIZE: u32 = 0x00_0200;

/// 初期化の断片の作り方。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitSpec {
	/// `mdhd` の時間の単位 (1 秒あたりの数)。0 も書ける
	pub timescale: u32,
	/// `mdhd` の版 (0 は 32 ビットの時刻、1 は 64 ビットの時刻)
	pub mdhd_version: u8,
	/// `mvex` に `trex` を入れるか (false なら空の `mvex`)
	pub has_trex: bool,
	/// `hdlr` の種類 (音声は `soun`)
	pub handler: [u8; 4],
}

impl InitSpec {
	/// 受け付けられる形の音声の初期化の断片の作り方を返す (`mdhd` は版 0)。
	///
	/// # 引数
	/// - `timescale`: `mdhd` の時間の単位
	///
	/// # 例
	/// `let spec = InitSpec { mdhd_version: 1, ..InitSpec::audio(44_100) };`
	pub fn audio(timescale: u32) -> Self {
		Self {
			timescale,
			mdhd_version: 0,
			has_trex: true,
			handler: *b"soun",
		}
	}
}

/// 断片 1 つの作り方。
///
/// - `trun` はサンプルごとの大きさを必ず持つ。`durations` が Some ならサンプルごとの長さも持ち、
///   None なら `tfhd` の既定の長さ (`default_duration`) を使う
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentSpec {
	/// `tfdt` の版 (0 は 32 ビット、1 は 64 ビット)
	pub tfdt_version: u8,
	/// `tfdt` の最初のサンプルの時刻。版 0 では 32 ビットに収める
	pub base_decode_time: u64,
	/// サンプルごとの大きさ (空ならサンプル 0 件の断片)
	pub sizes: Vec<u32>,
	/// サンプルごとの長さ。None なら `trun` に書かない
	pub durations: Option<Vec<u32>>,
	/// `tfhd` の既定の長さ (`durations` が None のときだけ書く)
	pub default_duration: u32,
	/// `trun` の data_offset (`moof` の先頭から中身までのバイト数)。
	/// `new` の後に `tfdt_version`・`sizes`・`durations` を変えたら `payload_offset` で合わせ直す
	pub data_offset: i32,
}

impl FragmentSpec {
	/// 受け付けられる形の断片の作り方を返す。data_offset は `mdat` の中身の先頭を指す。
	///
	/// # 引数
	/// - `sizes`: サンプルごとの大きさ
	/// - `durations`: サンプルごとの長さ (None なら既定の長さ `DEFAULT_SAMPLE_DURATION`)
	///
	/// # 例
	/// `let spec = FragmentSpec { data_offset: -8, ..FragmentSpec::new(vec![10], None) };`
	pub fn new(sizes: Vec<u32>, durations: Option<Vec<u32>>) -> Self {
		let mut spec = Self {
			tfdt_version: 0,
			base_decode_time: 0,
			sizes,
			durations,
			default_duration: DEFAULT_SAMPLE_DURATION,
			data_offset: 0,
		};
		spec.data_offset = payload_offset(&spec);
		spec
	}

	/// サンプルごとの長さ (`durations` が None なら既定の長さを数だけ並べる)。
	///
	/// # 例
	/// `assert_eq!(info.sample_durations, spec.expected_durations());`
	pub fn expected_durations(&self) -> Vec<u32> {
		self.durations
			.clone()
			.unwrap_or_else(|| vec![self.default_duration; self.sizes.len()])
	}
}

/// 箱を組む (32 ビットの大きさ)。
///
/// # 引数
/// - `kind`: 箱の種類
/// - `body`: 中身
///
/// # 例
/// `let mdat = boxed(b"mdat", &payload);`
pub fn boxed(kind: &[u8; 4], body: &[u8]) -> Vec<u8> {
	let size = u32::try_from(BOX_HEADER_LEN + body.len()).expect("試験の箱は 4GB 未満");
	let mut out = Vec::with_capacity(BOX_HEADER_LEN + body.len());
	out.extend_from_slice(&size.to_be_bytes());
	out.extend_from_slice(kind);
	out.extend_from_slice(body);
	out
}

/// 版と旗を持つ完全な箱を組む。
///
/// # 例
/// `let tfhd = full_box(b"tfhd", 0, 0x02_0000, &TRACK_ID.to_be_bytes());`
pub fn full_box(kind: &[u8; 4], version: u8, flags: u32, body: &[u8]) -> Vec<u8> {
	let mut with_header = ((u32::from(version) << VERSION_SHIFT) | flags)
		.to_be_bytes()
		.to_vec();
	with_header.extend_from_slice(body);
	boxed(kind, &with_header)
}

/// 箱の並びを中身にした入れ子の箱を組む。
///
/// # 例
/// `let traf = container(b"traf", &[tfhd, tfdt, trun]);`
pub fn container(kind: &[u8; 4], children: &[Vec<u8>]) -> Vec<u8> {
	boxed(kind, &children.concat())
}

/// 版 0 なら 32 ビット、版 1 なら 64 ビットで値を書く。
fn put_versioned(out: &mut Vec<u8>, version: u8, value: u64) {
	if version == 0 {
		let value = u32::try_from(value).expect("版 0 の値は 32 ビットに収める");
		out.extend_from_slice(&value.to_be_bytes());
	} else {
		out.extend_from_slice(&value.to_be_bytes());
	}
}

/// 単位行列を書く。
fn put_matrix(out: &mut Vec<u8>) {
	for value in UNITY_MATRIX {
		out.extend_from_slice(&value.to_be_bytes());
	}
}

/// `mvhd` (版 0、長さ 0) を組む。
fn mvhd() -> Vec<u8> {
	let mut body = Vec::new();
	body.extend_from_slice(&0u32.to_be_bytes()); // 作成の時刻
	body.extend_from_slice(&0u32.to_be_bytes()); // 変更の時刻
	body.extend_from_slice(&MOVIE_TIMESCALE.to_be_bytes());
	body.extend_from_slice(&0u32.to_be_bytes()); // 長さ
	body.extend_from_slice(&FIXED_16_16_ONE.to_be_bytes());
	body.extend_from_slice(&FIXED_8_8_ONE.to_be_bytes());
	body.extend_from_slice(&[0u8; 10]); // 予約
	put_matrix(&mut body);
	body.extend_from_slice(&[0u8; 24]); // pre_defined
	body.extend_from_slice(&(TRACK_ID + 1).to_be_bytes()); // next_track_ID
	full_box(b"mvhd", 0, 0, &body)
}

/// `tkhd` (版 0、長さ 0) を組む。
fn tkhd() -> Vec<u8> {
	let mut body = Vec::new();
	body.extend_from_slice(&0u32.to_be_bytes()); // 作成の時刻
	body.extend_from_slice(&0u32.to_be_bytes()); // 変更の時刻
	body.extend_from_slice(&TRACK_ID.to_be_bytes());
	body.extend_from_slice(&0u32.to_be_bytes()); // 予約
	body.extend_from_slice(&0u32.to_be_bytes()); // 長さ
	body.extend_from_slice(&[0u8; 8]); // 予約
	body.extend_from_slice(&0u16.to_be_bytes()); // layer
	body.extend_from_slice(&0u16.to_be_bytes()); // alternate_group
	body.extend_from_slice(&FIXED_8_8_ONE.to_be_bytes());
	body.extend_from_slice(&0u16.to_be_bytes()); // 予約
	put_matrix(&mut body);
	body.extend_from_slice(&0u32.to_be_bytes()); // 幅
	body.extend_from_slice(&0u32.to_be_bytes()); // 高さ
	full_box(b"tkhd", 0, TKHD_ENABLED_IN_MOVIE, &body)
}

/// `mdhd` (長さ 0) を組む。
fn mdhd(version: u8, timescale: u32) -> Vec<u8> {
	let mut body = Vec::new();
	put_versioned(&mut body, version, 0); // 作成の時刻
	put_versioned(&mut body, version, 0); // 変更の時刻
	body.extend_from_slice(&timescale.to_be_bytes());
	put_versioned(&mut body, version, 0); // 長さ
	body.extend_from_slice(&MDHD_LANGUAGE.to_be_bytes());
	body.extend_from_slice(&0u16.to_be_bytes()); // pre_defined
	full_box(b"mdhd", version, 0, &body)
}

/// `hdlr` を組む。名前は空。
fn hdlr(handler: &[u8; 4]) -> Vec<u8> {
	let mut body = Vec::new();
	body.extend_from_slice(&0u32.to_be_bytes()); // pre_defined
	body.extend_from_slice(handler);
	body.extend_from_slice(&[0u8; 12]); // 予約
	body.push(0); // 名前 (空の文字列)
	full_box(b"hdlr", 0, 0, &body)
}

/// サンプルの無い `stbl` を組む (`stsd` は項目 0 件)。
fn empty_stbl() -> Vec<u8> {
	let zero = 0u32.to_be_bytes();
	container(
		b"stbl",
		&[
			full_box(b"stsd", 0, 0, &zero),
			full_box(b"stts", 0, 0, &zero),
			full_box(b"stsc", 0, 0, &zero),
			full_box(b"stsz", 0, 0, &[zero, zero].concat()),
			full_box(b"stco", 0, 0, &zero),
		],
	)
}

/// `minf` (`smhd` + `dinf` + サンプルの無い `stbl`) を組む。
fn minf() -> Vec<u8> {
	// smhd: balance (2)、予約 (2)
	let smhd = full_box(b"smhd", 0, 0, &[0u8; 4]);
	let url = full_box(b"url ", 0, DREF_SELF_CONTAINED, &[]);
	let mut dref_body = 1u32.to_be_bytes().to_vec(); // entry_count
	dref_body.extend_from_slice(&url);
	let dinf = container(b"dinf", &[full_box(b"dref", 0, 0, &dref_body)]);
	container(b"minf", &[smhd, dinf, empty_stbl()])
}

/// `trex` (既定の長さ `DEFAULT_SAMPLE_DURATION`、既定の大きさ 0) を組む。
fn trex() -> Vec<u8> {
	let mut body = Vec::new();
	body.extend_from_slice(&TRACK_ID.to_be_bytes());
	body.extend_from_slice(&1u32.to_be_bytes()); // default_sample_description_index
	body.extend_from_slice(&DEFAULT_SAMPLE_DURATION.to_be_bytes());
	body.extend_from_slice(&0u32.to_be_bytes()); // default_sample_size
	body.extend_from_slice(&0u32.to_be_bytes()); // default_sample_flags
	full_box(b"trex", 0, 0, &body)
}

/// 初期化の断片 (`ftyp` + `moov`) を組む。
///
/// - `moov` は `mvhd`・`trak` (`tkhd`・`mdia`)・`mvex` を持つ。`mvhd` と `tkhd` は版 0
///
/// # 引数
/// - `spec`: 作り方
///
/// # 戻り値
/// 初期化の断片のバイト列
///
/// # 例
/// `let info = parse_init(&init(&InitSpec::audio(48_000))).unwrap();`
pub fn init(spec: &InitSpec) -> Vec<u8> {
	let mut ftyp_body = Vec::new();
	ftyp_body.extend_from_slice(b"iso6");
	ftyp_body.extend_from_slice(&0u32.to_be_bytes()); // minor_version
	ftyp_body.extend_from_slice(b"iso6");
	ftyp_body.extend_from_slice(b"mp41");
	let ftyp = boxed(b"ftyp", &ftyp_body);
	let mdia = container(
		b"mdia",
		&[
			mdhd(spec.mdhd_version, spec.timescale),
			hdlr(&spec.handler),
			minf(),
		],
	);
	let trak = container(b"trak", &[tkhd(), mdia]);
	let mvex_children = if spec.has_trex { vec![trex()] } else { vec![] };
	let mvex = container(b"mvex", &mvex_children);
	let moov = container(b"moov", &[mvhd(), trak, mvex]);
	[ftyp, moov].concat()
}

/// 断片の `moof` を組む。
fn moof(spec: &FragmentSpec) -> Vec<u8> {
	let mfhd = full_box(b"mfhd", 0, 0, &1u32.to_be_bytes()); // sequence_number
	let mut tfhd_flags = TFHD_DEFAULT_BASE_IS_MOOF;
	let mut tfhd_body = TRACK_ID.to_be_bytes().to_vec();
	if spec.durations.is_none() {
		tfhd_flags |= TFHD_DEFAULT_DURATION;
		tfhd_body.extend_from_slice(&spec.default_duration.to_be_bytes());
	}
	let tfhd = full_box(b"tfhd", 0, tfhd_flags, &tfhd_body);
	let mut tfdt_body = Vec::new();
	put_versioned(&mut tfdt_body, spec.tfdt_version, spec.base_decode_time);
	let tfdt = full_box(b"tfdt", spec.tfdt_version, 0, &tfdt_body);
	let mut trun_flags = TRUN_DATA_OFFSET | TRUN_SAMPLE_SIZE;
	if let Some(durations) = &spec.durations {
		assert_eq!(durations.len(), spec.sizes.len(), "長さと大きさの数が違う");
		trun_flags |= TRUN_SAMPLE_DURATION;
	}
	let count = u32::try_from(spec.sizes.len()).expect("試験のサンプルの数は 32 ビットに収める");
	let mut trun_body = count.to_be_bytes().to_vec();
	trun_body.extend_from_slice(&spec.data_offset.to_be_bytes());
	for (index, size) in spec.sizes.iter().enumerate() {
		if let Some(durations) = &spec.durations {
			trun_body.extend_from_slice(&durations[index].to_be_bytes());
		}
		trun_body.extend_from_slice(&size.to_be_bytes());
	}
	let trun = full_box(b"trun", 0, trun_flags, &trun_body);
	let traf = container(b"traf", &[tfhd, tfdt, trun]);
	container(b"moof", &[mfhd, traf])
}

/// `mdat` の中身の先頭を指す data_offset (`moof` の大きさ + `mdat` の見出し)。
///
/// - `moof` の大きさは data_offset の値によらないため、`spec.data_offset` は見ない
///
/// # 例
/// `assert_eq!(info.payload_start, payload_offset(&spec) as u64);`
pub fn payload_offset(spec: &FragmentSpec) -> i32 {
	i32::try_from(moof(spec).len() + BOX_HEADER_LEN).expect("試験の moof は 2GB 未満")
}

/// `moof` の大きさ (断片の先頭から `mdat` の見出しまで)。
///
/// # 例
/// `let cut = &bytes[..moof_len(&spec) - 1];`
pub fn moof_len(spec: &FragmentSpec) -> usize {
	moof(spec).len()
}

/// 断片の中身 (`mdat` の中身)。サンプル `i` は `i % FILL_PERIOD` の値で大きさの分だけ埋める。
///
/// # 例
/// `assert_eq!(&file[start..start + len], payload(&spec));`
pub fn payload(spec: &FragmentSpec) -> Vec<u8> {
	let mut out = Vec::new();
	for (index, &size) in spec.sizes.iter().enumerate() {
		// 埋める値は FILL_PERIOD (251) 未満なので u8 に収まる
		let fill = (index % FILL_PERIOD) as u8;
		out.resize(out.len() + size as usize, fill);
	}
	out
}

/// 断片 1 つ (`moof` + `mdat`) を組む。
///
/// # 引数
/// - `spec`: 作り方
///
/// # 戻り値
/// 断片のバイト列
///
/// # 例
/// `let info = parse_fragment(&fragment(&FragmentSpec::new(vec![10, 20], None)), &init).unwrap();`
pub fn fragment(spec: &FragmentSpec) -> Vec<u8> {
	[moof(spec), boxed(b"mdat", &payload(spec))].concat()
}

/// 箱の入れ子を `path` の順にたどり、最後の箱の中身 (見出しを除く) の `data` の中の範囲を返す。
///
/// - 各段で最初に見つかった箱に入る。64 ビットの大きさと、終わりまで続く箱 (大きさ 0) も読む
/// - 見つからない、箱が `data` からはみ出す、大きさが壊れているときは None
/// - 版と旗の後ろに子を持つ箱 (`stsd` など) の中には入れない
///
/// # 引数
/// - `data`: 箱の並び
/// - `path`: たどる種類の並び (空なら None)
///
/// # 例
/// `let range = find_box_range(&bytes, &[b"moof", b"traf", b"trun"]).unwrap();`
pub fn find_box_range(data: &[u8], path: &[&[u8; 4]]) -> Option<Range<usize>> {
	let (first, rest) = path.split_first()?;
	let mut offset = 0usize;
	while offset.checked_add(BOX_HEADER_LEN)? <= data.len() {
		let size32 = u32::from_be_bytes(data[offset..offset + 4].try_into().ok()?);
		let kind = &data[offset + 4..offset + BOX_HEADER_LEN];
		let (header_len, size) = match size32 {
			SIZE_IS_LARGE => {
				let large = data.get(offset + BOX_HEADER_LEN..offset + LARGE_BOX_HEADER_LEN)?;
				let size = usize::try_from(u64::from_be_bytes(large.try_into().ok()?)).ok()?;
				(LARGE_BOX_HEADER_LEN, size)
			}
			SIZE_TO_END => (BOX_HEADER_LEN, data.len() - offset),
			size => (BOX_HEADER_LEN, size as usize),
		};
		if size < header_len {
			return None;
		}
		let end = offset.checked_add(size)?;
		if kind == first.as_slice() {
			if end > data.len() {
				return None;
			}
			let body = offset + header_len..end;
			if rest.is_empty() {
				return Some(body);
			}
			let inner = find_box_range(&data[body.clone()], rest)?;
			return Some(body.start + inner.start..body.start + inner.end);
		}
		offset = end;
	}
	None
}

/// 箱の入れ子を `path` の順にたどり、最後の箱の中身 (見出しを除く) を返す。
///
/// # 引数
/// - `data`: 箱の並び
/// - `path`: たどる種類の並び
///
/// # 戻り値
/// 中身。見つからなければ None
///
/// # 例
/// `let stsz = find_box(&head, &[b"moov", b"trak", b"mdia", b"minf", b"stbl", b"stsz"]).unwrap();`
pub fn find_box<'a>(data: &'a [u8], path: &[&[u8; 4]]) -> Option<&'a [u8]> {
	find_box_range(data, path).map(|range| &data[range])
}

/// `data` の `at` から 32 ビットの大端の整数を読む。
///
/// # 例
/// `let count = read_u32(stsz, 8);`
pub fn read_u32(data: &[u8], at: usize) -> u32 {
	u32::from_be_bytes(data[at..at + 4].try_into().expect("4 バイト"))
}

/// `data` の `at` から 64 ビットの大端の整数を読む。
///
/// # 例
/// `let offset = read_u64(co64, 8);`
pub fn read_u64(data: &[u8], at: usize) -> u64 {
	u64::from_be_bytes(data[at..at + 8].try_into().expect("8 バイト"))
}
