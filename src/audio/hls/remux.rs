//! MP4 の箱の読み書き。断片化した MP4 (fMP4) を、断片化していない 1 つの MP4 に組み直す。
//!
//! - `parse_init` が初期化の断片 (`ftyp` + `moov`) を読む
//! - `parse_fragment` が断片の先頭 (`mdat` の見出しまで) を読み、サンプルの長さと大きさ、中身の位置を取り出す
//! - `remux_head` が `ftyp` + 組み直した `moov` + `mdat` の見出しを作る。その後ろに各断片の中身を順に並べると
//!   1 つの MP4 になる (`styp`・`sidx`・`moof` は置かない)
//! - 組み直した `moov` はサンプルの表 (`stts`・`stsc`・`stsz`・`co64`) をすべて持つため、
//!   symphonia のシークは表だけで飛ぶ先を決め、途中の断片を読まない
//! - 想定の形 (`traf` 1 つ、`trun` 1 つ、`data_offset` あり、`base_data_offset` なし、中身が `mdat` と一致) から
//!   外れたものは組み直さずに断る

use bytes::Bytes;

use super::HlsError;

/// 箱の種類。
type Kind = [u8; 4];

const FTYP: &Kind = b"ftyp";
const MOOV: &Kind = b"moov";
const MVHD: &Kind = b"mvhd";
const TRAK: &Kind = b"trak";
const TKHD: &Kind = b"tkhd";
const EDTS: &Kind = b"edts";
const MDIA: &Kind = b"mdia";
const MDHD: &Kind = b"mdhd";
const HDLR: &Kind = b"hdlr";
const MINF: &Kind = b"minf";
const STBL: &Kind = b"stbl";
const STSD: &Kind = b"stsd";
const STTS: &Kind = b"stts";
const STSC: &Kind = b"stsc";
const STSZ: &Kind = b"stsz";
const CO64: &Kind = b"co64";
const MVEX: &Kind = b"mvex";
const TREX: &Kind = b"trex";
const MOOF: &Kind = b"moof";
const TRAF: &Kind = b"traf";
const TFHD: &Kind = b"tfhd";
const TRUN: &Kind = b"trun";
const MDAT: &Kind = b"mdat";
/// 暗号化の情報を持つ箱。`traf` の中にあれば断る
const ENCRYPTION_KINDS: [&Kind; 3] = [b"senc", b"saiz", b"saio"];
/// 音声のトラックの `hdlr` の種類
const HANDLER_SOUND: &Kind = b"soun";

/// 箱の見出しの大きさ (32 ビットの大きさ + 種類)
const HEADER_LEN: usize = 8;
/// 64 ビットの大きさを持つ箱の見出しの大きさ
const LARGE_HEADER_LEN: usize = 16;
/// `stsz` の 1 項目 (サンプル 1 つの大きさ、u32) のバイト数。
const STSZ_ENTRY_LEN: usize = 4;
/// `co64` の 1 項目 (断片 1 つの中身の位置、u64) のバイト数。
const CO64_ENTRY_LEN: usize = 8;
/// 大きさの欄がこの値なら、種類の後ろに 64 ビットの大きさが続く
const SIZE_IS_LARGE: u32 = 1;
/// 大きさの欄がこの値なら、箱はファイルの終わりまで続く (扱わない)
const SIZE_TO_END: u32 = 0;
/// 版と旗の欄から旗を取り出す印
const FLAGS_MASK: u32 = 0x00FF_FFFF;
/// 版と旗の欄の版の位置 (ビット)
const VERSION_SHIFT: u32 = 24;
/// 組み直した箱の `stsc` のサンプルの説明の番号 (`stsd` の最初の項目)
const SAMPLE_DESCRIPTION_INDEX: u32 = 1;
/// 1 つの断片で受け付けるサンプルの数の上限。
/// - 実物の断片 (AAC、約 10 秒) は 1 断片あたり約 430 サンプル。48kHz で 1 分の断片でも約 2,800
/// - 100,000 は AAC 44.1kHz で約 38 分に当たり、実物から大きく離した上で、
///   壊れた `sample_count` による大きな領域の確保と長い同期の繰り返しを防ぐ (2 つの表で約 800KB まで)
const MAX_SAMPLES_PER_FRAGMENT: usize = 100_000;
/// 目録の全断片で受け付けるサンプルの数の合計の上限。
/// - 断片ごとの上限と断片の数の上限 (`soundcloud.max_segments`、既定 2,000) の積は 2 億で、
///   壊れた一覧と断片で表 (サンプルごとに大きさと長さで 8 バイト、組み直した `stsz` で 4 バイト) が数 GB に膨らみうる
/// - 4,000,000 は AAC 44.1kHz (1 サンプル 1,024) で約 26 時間に当たる。既定の上限の一覧 (2,000 断片 × 約 10 秒、
///   約 86 万サンプル) の 4 倍以上の余裕を残し、表を約 48MB までに抑える
pub(crate) const MAX_TOTAL_SAMPLES: usize = 4_000_000;
/// サンプルの数の合計が `MAX_TOTAL_SAMPLES` を超えたときの理由。断片ごとの上限と同じく目録を作らずに予備の入力へ回す
pub(crate) const TOO_MANY_TOTAL_SAMPLES: &str = "too many samples";

/// `tfhd` の旗: base_data_offset がある
const TFHD_BASE_DATA_OFFSET: u32 = 0x00_0001;
/// `tfhd` の旗: sample_description_index がある
const TFHD_SAMPLE_DESCRIPTION_INDEX: u32 = 0x00_0002;
/// `tfhd` の旗: default_sample_duration がある
const TFHD_DEFAULT_DURATION: u32 = 0x00_0008;
/// `tfhd` の旗: default_sample_size がある
const TFHD_DEFAULT_SIZE: u32 = 0x00_0010;
/// `tfhd` の旗: default_sample_flags がある
const TFHD_DEFAULT_FLAGS: u32 = 0x00_0020;
/// `tfhd` の旗: サンプルの無い断片
const TFHD_DURATION_IS_EMPTY: u32 = 0x01_0000;
/// `trun` の旗: data_offset がある
const TRUN_DATA_OFFSET: u32 = 0x00_0001;
/// `trun` の旗: first_sample_flags がある
const TRUN_FIRST_SAMPLE_FLAGS: u32 = 0x00_0004;
/// `trun` の旗: サンプルごとの長さがある
const TRUN_SAMPLE_DURATION: u32 = 0x00_0100;
/// `trun` の旗: サンプルごとの大きさがある
const TRUN_SAMPLE_SIZE: u32 = 0x00_0200;
/// `trun` の旗: サンプルごとの旗がある
const TRUN_SAMPLE_FLAGS: u32 = 0x00_0400;
/// `trun` の旗: サンプルごとの合成の時刻のずれがある
const TRUN_SAMPLE_CTO: u32 = 0x00_0800;

/// `tkhd` の track_id の後ろの予約の欄の大きさ
const TKHD_RESERVED_LEN: usize = 4;
/// 時刻の欄の後ろの 32 ビットの欄 (mvhd と mdhd は timescale、tkhd は track_id) の大きさ
const TIME_FIELD_LEN: usize = 4;

/// 断片の先頭の読み取りの失敗。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FragmentError {
	/// `mdat` の見出しまで読むには、ファイルの先頭からこのバイト数が要る
	#[error("断片の見出しを読むには {0} バイト要ります")]
	NeedMore(usize),
	/// 想定の形から外れた
	#[error("断片が想定の形から外れています: {0}")]
	Unexpected(&'static str),
}

/// 読み取った初期化の断片。
///
/// - `ftyp` と `moov` は組み直しで写すために箱のまま持つ
/// - トラックは 1 つ (音声) だけを受け付ける
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitInfo {
	track_id: u32,
	default_duration: u32,
	default_size: u32,
	movie_timescale: u32,
	media_timescale: u32,
	ftyp: Vec<u8>,
	moov: Vec<u8>,
}

impl InitInfo {
	/// トラックの番号 (`tkhd` の track_id)。
	///
	/// # 戻り値
	/// トラックの番号
	///
	/// # 呼び出し例
	/// `assert_eq!(init.track_id(), 1);`
	pub fn track_id(&self) -> u32 {
		self.track_id
	}

	/// メディアの時間の単位 (`mdhd` の timescale。1 秒あたりの数)。
	///
	/// # 戻り値
	/// 時間の単位
	///
	/// # 呼び出し例
	/// `let secs = total as f64 / init.media_timescale() as f64;`
	pub fn media_timescale(&self) -> u32 {
		self.media_timescale
	}
}

/// 断片のファイルの中の、中身の一部 (`mdat` 1 つの中身)。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PayloadPart {
	/// 断片のファイルの中の開始バイト
	pub start: u64,
	/// 大きさ
	pub len: u64,
}

/// 断片 1 つから読んだサンプルの表と中身の位置。
///
/// - 断片に `moof` + `mdat` の組が複数あるとき (`parse_fragment_parts`)、サンプルの表は組の順につなぎ、
///   中身は `parts` の順につないだものとして扱う
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentInfo {
	/// 断片のファイルの中での中身 (最初の `mdat` の中身) の位置
	pub payload_start: u64,
	/// 中身の大きさ (サンプルの大きさの合計。組が複数なら全組の合計)
	pub payload_len: u64,
	/// サンプルごとの大きさ
	pub sample_sizes: Vec<u32>,
	/// サンプルごとの長さ (`mdhd` の時間の単位)
	pub sample_durations: Vec<u32>,
	/// 中身の部分 (組ごとの `mdat` の中身)。組が 1 つなら `payload_start` と `payload_len` の 1 件
	pub parts: Vec<PayloadPart>,
}

/// 箱 1 つ (見出しを含む全体) への参照。
#[derive(Debug, Clone, Copy)]
struct RawBox<'a> {
	kind: Kind,
	header_len: usize,
	bytes: &'a [u8],
}

impl<'a> RawBox<'a> {
	/// 見出しを除いた中身を返す。
	///
	/// # 戻り値
	/// 中身のバイト列
	///
	/// # 呼び出し例
	/// `let body = raw.body();`
	fn body(&self) -> &'a [u8] {
		&self.bytes[self.header_len..]
	}
}

/// 箱の見出しの読み取りの結果。
enum HeaderRead {
	/// 見出しを読むには、データの先頭からこのバイト数が要る
	Need(usize),
	/// 読めた見出し
	Header {
		kind: Kind,
		header_len: usize,
		size: u64,
	},
}

/// 先頭から順に大端 (big endian) で値を読む。範囲の外を読もうとしたら誤りを返す。
struct ByteReader<'a> {
	data: &'a [u8],
	pos: usize,
}

impl<'a> ByteReader<'a> {
	/// `data` の先頭から読む器を作る。
	///
	/// # 呼び出し例
	/// `let mut r = ByteReader::new(raw.body());`
	fn new(data: &'a [u8]) -> Self {
		Self { data, pos: 0 }
	}

	/// `len` バイトを読む。
	///
	/// # エラー
	/// 残りが足りなければ `"truncated box"`。
	///
	/// # 呼び出し例
	/// `let rest = r.take(4)?;`
	fn take(&mut self, len: usize) -> Result<&'a [u8], &'static str> {
		let end = self.pos.checked_add(len).ok_or("truncated box")?;
		let slice = self.data.get(self.pos..end).ok_or("truncated box")?;
		self.pos = end;
		Ok(slice)
	}

	/// 32 ビットの符号なし整数を読む。
	///
	/// # エラー
	/// 残りが足りなければ `"truncated box"`。
	///
	/// # 呼び出し例
	/// `let flags = r.u32()?;`
	fn u32(&mut self) -> Result<u32, &'static str> {
		let mut bytes = [0u8; 4];
		bytes.copy_from_slice(self.take(4)?);
		Ok(u32::from_be_bytes(bytes))
	}

	/// 64 ビットの符号なし整数を読む。
	///
	/// # エラー
	/// 残りが足りなければ `"truncated box"`。
	///
	/// # 呼び出し例
	/// `let ctime = r.u64()?;`
	fn u64(&mut self) -> Result<u64, &'static str> {
		let mut bytes = [0u8; 8];
		bytes.copy_from_slice(self.take(8)?);
		Ok(u64::from_be_bytes(bytes))
	}

	/// 版に応じて 32 ビット (版 0) か 64 ビット (版 1) の整数を読む。
	///
	/// # エラー
	/// 残りが足りなければ `"truncated box"`。
	///
	/// # 呼び出し例
	/// `let duration = r.versioned(version)?;`
	fn versioned(&mut self, version: u8) -> Result<u64, &'static str> {
		if version == 0 {
			self.u32().map(u64::from)
		} else {
			self.u64()
		}
	}

	/// 読んでいない残りを返す。
	///
	/// # 呼び出し例
	/// `let rest = r.rest();`
	fn rest(&self) -> &'a [u8] {
		self.data.get(self.pos..).unwrap_or_default()
	}

	/// 残りのバイト数を返す。
	///
	/// # 呼び出し例
	/// `if r.remaining() < 8 { ... }`
	fn remaining(&self) -> usize {
		self.data.len().saturating_sub(self.pos)
	}
}

/// `data` の `offset` にある箱の見出しを読む。データが足りなければ要るバイト数を返す。
///
/// # 引数
/// - `data`: 読むデータ (ファイルの先頭の一部でもよい)
/// - `offset`: 箱の位置
///
/// # 戻り値
/// 読めた見出し、または `HeaderRead::Need`
///
/// # エラー
/// 大きさが 0 (ファイルの終わりまで) か、見出しより小さいとき。
///
/// # 呼び出し例
/// `let header = read_header(head, 0)?;`
fn read_header(data: &[u8], offset: usize) -> Result<HeaderRead, &'static str> {
	let need = offset
		.checked_add(HEADER_LEN)
		.ok_or("box offset overflow")?;
	let Some(head) = data.get(offset..need) else {
		return Ok(HeaderRead::Need(need));
	};
	let mut reader = ByteReader::new(head);
	let size32 = reader.u32()?;
	let mut kind = [0u8; 4];
	kind.copy_from_slice(reader.take(4)?);
	let (size, header_len) = match size32 {
		SIZE_TO_END => return Err("box size 0 is not supported"),
		SIZE_IS_LARGE => {
			let need = offset
				.checked_add(LARGE_HEADER_LEN)
				.ok_or("box offset overflow")?;
			let Some(large) = data.get(offset + HEADER_LEN..need) else {
				return Ok(HeaderRead::Need(need));
			};
			(ByteReader::new(large).u64()?, LARGE_HEADER_LEN)
		}
		size => (u64::from(size), HEADER_LEN),
	};
	if size < header_len as u64 {
		return Err("box smaller than its header");
	}
	Ok(HeaderRead::Header {
		kind,
		header_len,
		size,
	})
}

/// `data` を箱の並びとして読む。すべての箱が `data` に収まっていなければ誤りを返す。
///
/// # 引数
/// - `data`: 箱の並び (入れ子の箱の中身など)
///
/// # 戻り値
/// 並びの順の箱
///
/// # エラー
/// 箱が途中で切れている、大きさが壊れているとき。
///
/// # 呼び出し例
/// `let children = read_boxes(moov.body())?;`
fn read_boxes(data: &[u8]) -> Result<Vec<RawBox<'_>>, &'static str> {
	let mut boxes = Vec::new();
	let mut offset = 0usize;
	while offset < data.len() {
		let HeaderRead::Header {
			kind,
			header_len,
			size,
		} = read_header(data, offset)?
		else {
			return Err("truncated box header");
		};
		let size = usize::try_from(size).map_err(|_| "box too large")?;
		let end = offset.checked_add(size).ok_or("box too large")?;
		let bytes = data.get(offset..end).ok_or("truncated box")?;
		boxes.push(RawBox {
			kind,
			header_len,
			bytes,
		});
		offset = end;
	}
	Ok(boxes)
}

/// 種類が `kind` の箱をちょうど 1 つ探す。
///
/// # 引数
/// - `boxes`: 箱の並び
/// - `kind`: 探す種類
/// - `reason`: 0 個か 2 個以上のときの誤りの理由
///
/// # 戻り値
/// 見つけた箱
///
/// # エラー
/// 0 個か 2 個以上なら `reason`。
///
/// # 呼び出し例
/// `let trak = only(&children, TRAK, "expected one trak")?;`
fn only<'a>(
	boxes: &[RawBox<'a>],
	kind: &Kind,
	reason: &'static str,
) -> Result<RawBox<'a>, &'static str> {
	let mut found = boxes.iter().filter(|b| &b.kind == kind);
	match (found.next(), found.next()) {
		(Some(first), None) => Ok(*first),
		_ => Err(reason),
	}
}

/// 完全な箱の中身の先頭から版と旗を読む。
///
/// # 引数
/// - `reader`: 中身の先頭を指す器
///
/// # 戻り値
/// (版, 旗)
///
/// # エラー
/// 中身が 4 バイトに満たないとき。
///
/// # 呼び出し例
/// `let (version, flags) = full_header(&mut r)?;`
fn full_header(reader: &mut ByteReader<'_>) -> Result<(u8, u32), &'static str> {
	let value = reader.u32()?;
	// 上位 8 ビットが版。u32 を 24 ビット右に送れば u8 に収まる
	Ok(((value >> VERSION_SHIFT) as u8, value & FLAGS_MASK))
}

/// `mvhd` または `mdhd` の timescale を読む。
///
/// # 引数
/// - `raw`: `mvhd` か `mdhd` の箱
///
/// # 戻り値
/// 1 秒あたりの数 (0 でない)
///
/// # エラー
/// 版が 0 と 1 以外、中身が足りない、timescale が 0 のとき。
///
/// # 呼び出し例
/// `let timescale = read_timescale(mvhd)?;`
fn read_timescale(raw: RawBox<'_>) -> Result<u32, &'static str> {
	let mut reader = ByteReader::new(raw.body());
	let (version, _) = full_header(&mut reader)?;
	if version > 1 {
		return Err("unsupported header version");
	}
	reader.versioned(version)?;
	reader.versioned(version)?;
	let timescale = reader.u32()?;
	if timescale == 0 {
		return Err("timescale is 0");
	}
	Ok(timescale)
}

/// `tkhd` の track_id を読む。
///
/// # 引数
/// - `raw`: `tkhd` の箱
///
/// # 戻り値
/// トラックの番号
///
/// # エラー
/// 版が 0 と 1 以外、中身が足りないとき。
///
/// # 呼び出し例
/// `let track_id = read_track_id(tkhd)?;`
fn read_track_id(raw: RawBox<'_>) -> Result<u32, &'static str> {
	let mut reader = ByteReader::new(raw.body());
	let (version, _) = full_header(&mut reader)?;
	if version > 1 {
		return Err("unsupported tkhd version");
	}
	reader.versioned(version)?;
	reader.versioned(version)?;
	reader.u32()
}

/// 初期化の断片 (`ftyp` + `moov`) を読む。
///
/// - トラックは 1 つで、`hdlr` が音声 (`soun`) のものだけを受け付ける
/// - `mvex` の中の、そのトラックの `trex` の既定の長さと大きさを持つ
/// - 初期化の `stsz` がサンプルを持っていたら断る (断片の外のサンプルを組み直しで落とすため)
///
/// # 引数
/// - `init`: 初期化の断片の全体
///
/// # 戻り値
/// 組み直しに使う情報
///
/// # エラー
/// 想定の形から外れたら `HlsError::UnexpectedShape`。
///
/// # 呼び出し例
/// ```ignore
/// let init = parse_init(&init_bytes)?;
/// ```
pub fn parse_init(init: &[u8]) -> Result<InitInfo, HlsError> {
	read_init(init).map_err(HlsError::UnexpectedShape)
}

/// `parse_init` の本体。誤りは理由の文字列で返す。
///
/// # エラー
/// 想定の形から外れた理由。
///
/// # 呼び出し例
/// `let init = read_init(bytes)?;`
fn read_init(init: &[u8]) -> Result<InitInfo, &'static str> {
	let top = read_boxes(init)?;
	let ftyp = only(&top, FTYP, "expected one ftyp")?;
	let moov = only(&top, MOOV, "expected one moov")?;
	let moov_children = read_boxes(moov.body())?;
	let movie_timescale = read_timescale(only(&moov_children, MVHD, "expected one mvhd")?)?;
	let trak = only(&moov_children, TRAK, "expected one trak")?;
	let trak_children = read_boxes(trak.body())?;
	let track_id = read_track_id(only(&trak_children, TKHD, "expected one tkhd")?)?;
	let mdia_children = read_boxes(only(&trak_children, MDIA, "expected one mdia")?.body())?;
	let media_timescale = read_timescale(only(&mdia_children, MDHD, "expected one mdhd")?)?;
	let hdlr = only(&mdia_children, HDLR, "expected one hdlr")?;
	// hdlr: 版と旗 (4)、pre_defined (4)、handler_type (4)
	let mut reader = ByteReader::new(hdlr.body());
	full_header(&mut reader)?;
	reader.u32()?;
	if reader.take(HANDLER_SOUND.len())? != HANDLER_SOUND {
		return Err("track is not audio");
	}
	let minf_children = read_boxes(only(&mdia_children, MINF, "expected one minf")?.body())?;
	let stbl_children = read_boxes(only(&minf_children, STBL, "expected one stbl")?.body())?;
	only(&stbl_children, STSD, "expected one stsd")?;
	if let Some(stsz) = stbl_children.iter().find(|b| &b.kind == STSZ) {
		// stsz: 版と旗 (4)、sample_size (4)、sample_count (4)
		let mut reader = ByteReader::new(stsz.body());
		full_header(&mut reader)?;
		reader.u32()?;
		if reader.u32()? != 0 {
			return Err("init has samples");
		}
	}
	let mvex_children = read_boxes(only(&moov_children, MVEX, "expected mvex")?.body())?;
	let (default_duration, default_size) = mvex_children
		.iter()
		.filter(|b| &b.kind == TREX)
		.find_map(|trex| read_trex(*trex, track_id).transpose())
		.ok_or("no trex for the track")??;
	Ok(InitInfo {
		track_id,
		default_duration,
		default_size,
		movie_timescale,
		media_timescale,
		ftyp: ftyp.bytes.to_vec(),
		moov: moov.bytes.to_vec(),
	})
}

/// `trex` が `track_id` のものなら、既定の長さと大きさを読む。
///
/// # 引数
/// - `raw`: `trex` の箱
/// - `track_id`: トラックの番号
///
/// # 戻り値
/// 別のトラックなら None。そのトラックなら (既定の長さ, 既定の大きさ)
///
/// # エラー
/// 中身が足りないとき。
///
/// # 呼び出し例
/// `let defaults = read_trex(trex, 1)?;`
fn read_trex(raw: RawBox<'_>, track_id: u32) -> Result<Option<(u32, u32)>, &'static str> {
	// trex: 版と旗 (4)、track_id (4)、default_sample_description_index (4)、
	// default_sample_duration (4)、default_sample_size (4)、default_sample_flags (4)
	let mut reader = ByteReader::new(raw.body());
	full_header(&mut reader)?;
	if reader.u32()? != track_id {
		return Ok(None);
	}
	reader.u32()?;
	let duration = reader.u32()?;
	let size = reader.u32()?;
	Ok(Some((duration, size)))
}

/// 断片の先頭 (`mdat` の見出しまで) を読み、サンプルの表と中身の位置を取り出す。
///
/// - 先頭から箱の大きさでたどり、`moof` の全体と `mdat` の見出しが要る。`styp`・`sidx` などは飛ばす
/// - サンプルの長さは `trun`、無ければ `tfhd`、さらに無ければ `trex` の既定値を使う。大きさも同じ
/// - 中身の位置は `moof` の位置 + `trun` の `data_offset`。`tfhd` の default-base-is-moof の有無は問わない
///   (`traf` が 1 つで `base_data_offset` が無ければ、どちらも `moof` の位置が起点になる)
///
/// # 引数
/// - `head`: 断片のファイルの先頭の一部 (全体でもよい)
/// - `init`: 初期化の断片から読んだ情報
///
/// # 戻り値
/// サンプルの表と中身の位置
///
/// # エラー
/// - `FragmentError::NeedMore(n)`: `head` が足りない。先頭から `n` バイトあれば先へ進める
///   (1 回の取り直しで足りるとは限らない。大きくなる値を返し続ける)
/// - `FragmentError::Unexpected`: `traf` や `trun` が 2 つ以上、`data_offset` が無い、`base_data_offset` がある、
///   トラックの番号が違う、中身が `mdat` の中身と一致しない、暗号化の箱があるなど
///
/// # 呼び出し例
/// ```ignore
/// match parse_fragment(&head, &init) {
///     Ok(info) => infos.push(info),
///     Err(FragmentError::NeedMore(n)) => { /* 先頭から n バイトまで取り直す */ }
///     Err(FragmentError::Unexpected(reason)) => return Err(HlsError::UnexpectedShape(reason)),
/// }
/// ```
pub fn parse_fragment(head: &[u8], init: &InitInfo) -> Result<FragmentInfo, FragmentError> {
	parse_pair(head, 0, init).map(|(info, _)| info)
}

/// 断片の全体から、`moof` + `mdat` の組をすべて読み、サンプルの表と中身の部分をつなぐ。
///
/// - 組は先頭から順にたどる。組の前の `styp`・`sidx` などは飛ばす
/// - 最後の `mdat` の終わりが断片の終わりと一致すること (後ろに何も残らないこと)
/// - 暗号化した断片を丸ごと解いた平文に使う (暗号化しない断片は先頭だけを Range で読むため使わない)
///
/// # 引数
/// - `whole`: 断片の全体 (暗号化した断片は解いて埋め草を外したもの)
/// - `init`: 初期化の断片から読んだ情報
///
/// # 戻り値
/// 組をつないだサンプルの表と、組ごとの中身の部分
///
/// # エラー
/// - `Unexpected("truncated fragment")`: 空、または組が途中で切れている
/// - `Unexpected("trailing data after mdat")`: 最後の組の後ろに、`moof` の無いデータが残る
/// - そのほか、組が想定の形から外れたとき `Unexpected`。`NeedMore` は返さない
///
/// # 呼び出し例
/// `let info = parse_fragment_parts(&plain, &init)?;`
pub fn parse_fragment_parts(whole: &[u8], init: &InitInfo) -> Result<FragmentInfo, FragmentError> {
	let mut offset = 0usize;
	let mut combined: Option<FragmentInfo> = None;
	while offset < whole.len() {
		if combined.is_some() && !has_moof_after(whole, offset) {
			return Err(FragmentError::Unexpected("trailing data after mdat"));
		}
		let (info, end) = parse_pair(whole, offset, init).map_err(|error| match error {
			FragmentError::NeedMore(_) => FragmentError::Unexpected("truncated fragment"),
			other => other,
		})?;
		let end = usize::try_from(end).map_err(|_| FragmentError::Unexpected("box too large"))?;
		if end > whole.len() {
			return Err(FragmentError::Unexpected("truncated fragment"));
		}
		combined = Some(match combined {
			None => info,
			Some(mut total) => {
				total.payload_len = total
					.payload_len
					.checked_add(info.payload_len)
					.ok_or(FragmentError::Unexpected("payload too large"))?;
				total.sample_sizes.extend(info.sample_sizes);
				total.sample_durations.extend(info.sample_durations);
				total.parts.extend(info.parts);
				total
			}
		});
		offset = end;
	}
	combined.ok_or(FragmentError::Unexpected("truncated fragment"))
}

/// `offset` から後ろの最上位の箱に `moof` があるか。箱が途中で切れていれば、そこまでで判断する。
///
/// # 引数
/// - `data`: 断片の全体
/// - `offset`: 調べ始める位置 (箱の境目)
///
/// # 戻り値
/// `moof` があれば true
///
/// # 呼び出し例
/// `if !has_moof_after(&whole, offset) { /* 後ろはごみ */ }`
fn has_moof_after(data: &[u8], mut offset: usize) -> bool {
	while let Ok(HeaderRead::Header { kind, size, .. }) = read_header(data, offset) {
		if &kind == MOOF {
			return true;
		}
		let Some(end) = usize::try_from(size)
			.ok()
			.and_then(|size| offset.checked_add(size))
		else {
			return false;
		};
		offset = end;
	}
	false
}

/// `start` から 1 組の `moof` + `mdat` を読む。
///
/// # 引数
/// - `data`: 断片の先頭の一部か全体
/// - `start`: 読み始める位置 (箱の境目)
/// - `init`: 初期化の断片から読んだ情報
///
/// # 戻り値
/// (組のサンプルの表と中身の位置, `mdat` の終わりの位置)
///
/// # エラー
/// `parse_fragment` と同じ
///
/// # 呼び出し例
/// `let (info, end) = parse_pair(&whole, 0, &init)?;`
fn parse_pair(
	data: &[u8],
	start: usize,
	init: &InitInfo,
) -> Result<(FragmentInfo, u64), FragmentError> {
	let head = data;
	let mut offset = start;
	let mut moof: Option<(usize, RawBox<'_>)> = None;
	let (mdat_body_start, mdat_body_len) = loop {
		let (kind, header_len, size) = match read_header(head, offset) {
			Ok(HeaderRead::Header {
				kind,
				header_len,
				size,
			}) => (kind, header_len, size),
			Ok(HeaderRead::Need(need)) => return Err(FragmentError::NeedMore(need)),
			Err(reason) => return Err(FragmentError::Unexpected(reason)),
		};
		if &kind == MDAT {
			let body_start = (offset + header_len) as u64;
			break (body_start, size - header_len as u64);
		}
		let end = usize::try_from(size)
			.ok()
			.and_then(|size| offset.checked_add(size))
			.ok_or(FragmentError::Unexpected("box too large"))?;
		if &kind == MOOF {
			if moof.is_some() {
				return Err(FragmentError::Unexpected("multiple moof"));
			}
			let Some(bytes) = head.get(offset..end) else {
				return Err(FragmentError::NeedMore(end));
			};
			moof = Some((
				offset,
				RawBox {
					kind,
					header_len,
					bytes,
				},
			));
		}
		offset = end;
	};
	let (moof_offset, moof) = moof.ok_or(FragmentError::Unexpected("mdat before moof"))?;
	let info = read_moof(moof, moof_offset as u64, mdat_body_len, init)
		.map_err(FragmentError::Unexpected)?;
	if info.payload_start != mdat_body_start || info.payload_len != mdat_body_len {
		return Err(FragmentError::Unexpected("samples do not match mdat"));
	}
	let end = mdat_body_start
		.checked_add(mdat_body_len)
		.ok_or(FragmentError::Unexpected("box too large"))?;
	Ok((info, end))
}

/// `tfhd` から読む既定値。
struct TrackFragmentDefaults {
	duration: u32,
	size: u32,
}

/// `moof` を読み、サンプルの表と中身の位置を取り出す。
///
/// # 引数
/// - `moof`: `moof` の箱
/// - `moof_offset`: 断片のファイルの中の `moof` の位置
/// - `mdat_body_len`: 直後の `mdat` の中身の大きさ (サンプルの数の確かめに使う)
/// - `init`: 初期化の断片から読んだ情報
///
/// # 戻り値
/// サンプルの表と中身の位置 (中身の位置と `mdat` の照合は呼び出し側がする)
///
/// # エラー
/// 想定の形から外れた理由。
///
/// # 呼び出し例
/// `let info = read_moof(moof, 76, 16410, &init)?;`
fn read_moof(
	moof: RawBox<'_>,
	moof_offset: u64,
	mdat_body_len: u64,
	init: &InitInfo,
) -> Result<FragmentInfo, &'static str> {
	let moof_children = read_boxes(moof.body())?;
	let traf = only(&moof_children, TRAF, "expected one traf")?;
	let traf_children = read_boxes(traf.body())?;
	if traf_children
		.iter()
		.any(|b| ENCRYPTION_KINDS.contains(&&b.kind))
	{
		return Err("encrypted fragment");
	}
	let defaults = read_tfhd(only(&traf_children, TFHD, "expected one tfhd")?, init)?;
	let trun = only(&traf_children, TRUN, "expected one trun")?;
	read_trun(trun, moof_offset, mdat_body_len, &defaults)
}

/// `tfhd` を読み、トラックの番号を確かめて既定値を返す。
///
/// # 引数
/// - `raw`: `tfhd` の箱
/// - `init`: 初期化の断片から読んだ情報 (トラックの番号と `trex` の既定値)
///
/// # 戻り値
/// サンプルの既定の長さと大きさ (`tfhd` に無ければ `trex` の値)
///
/// # エラー
/// トラックの番号が違う、`base_data_offset` がある、サンプルの無い断片、中身が足りないとき。
///
/// # 呼び出し例
/// `let defaults = read_tfhd(tfhd, &init)?;`
fn read_tfhd(raw: RawBox<'_>, init: &InitInfo) -> Result<TrackFragmentDefaults, &'static str> {
	let mut reader = ByteReader::new(raw.body());
	let (_, flags) = full_header(&mut reader)?;
	if reader.u32()? != init.track_id {
		return Err("track id differs from init");
	}
	if flags & TFHD_BASE_DATA_OFFSET != 0 {
		return Err("base_data_offset present");
	}
	if flags & TFHD_DURATION_IS_EMPTY != 0 {
		return Err("empty fragment");
	}
	if flags & TFHD_SAMPLE_DESCRIPTION_INDEX != 0 {
		reader.u32()?;
	}
	let duration = if flags & TFHD_DEFAULT_DURATION != 0 {
		reader.u32()?
	} else {
		init.default_duration
	};
	let size = if flags & TFHD_DEFAULT_SIZE != 0 {
		reader.u32()?
	} else {
		init.default_size
	};
	if flags & TFHD_DEFAULT_FLAGS != 0 {
		reader.u32()?;
	}
	Ok(TrackFragmentDefaults { duration, size })
}

/// `trun` を読み、サンプルの表と中身の位置を取り出す。
///
/// # 引数
/// - `raw`: `trun` の箱
/// - `moof_offset`: 断片のファイルの中の `moof` の位置 (`data_offset` の起点)
/// - `mdat_body_len`: 直後の `mdat` の中身の大きさ
/// - `defaults`: `tfhd` (または `trex`) の既定値
///
/// - サンプルの数は、領域を取る前に上限 (`MAX_SAMPLES_PER_FRAGMENT`)、`mdat` の中身の大きさ
///   (サンプルは 1 バイト以上)、表の大きさで確かめる。大きさが既定値だけなら、数 × 既定の大きさが
///   `mdat` の中身と一致することも先に確かめる (表が無いと箱の大きさで数を抑えられないため)
///
/// # 戻り値
/// サンプルの表と中身の位置
///
/// # エラー
/// `data_offset` が無い、サンプルが 0 個か上限を超える、サンプルの数が中身や `mdat` に収まらない、
/// 長さか大きさが 0、中身の位置が負のとき。
///
/// # 呼び出し例
/// `let info = read_trun(trun, 76, 16410, &defaults)?;`
fn read_trun(
	raw: RawBox<'_>,
	moof_offset: u64,
	mdat_body_len: u64,
	defaults: &TrackFragmentDefaults,
) -> Result<FragmentInfo, &'static str> {
	let mut reader = ByteReader::new(raw.body());
	let (_, flags) = full_header(&mut reader)?;
	let count = reader.u32()? as usize;
	if count == 0 {
		return Err("trun has no samples");
	}
	if count > MAX_SAMPLES_PER_FRAGMENT {
		return Err("too many samples in fragment");
	}
	if count as u64 > mdat_body_len {
		return Err("more samples than mdat bytes");
	}
	if flags & TRUN_SAMPLE_SIZE == 0
		&& (count as u64).checked_mul(u64::from(defaults.size)) != Some(mdat_body_len)
	{
		return Err("samples do not match mdat");
	}
	if flags & TRUN_DATA_OFFSET == 0 {
		return Err("data_offset missing");
	}
	// data_offset は符号付き 32 ビット
	let data_offset = i64::from(reader.u32()? as i32);
	if flags & TRUN_FIRST_SAMPLE_FLAGS != 0 {
		reader.u32()?;
	}
	let per_sample = [
		TRUN_SAMPLE_DURATION,
		TRUN_SAMPLE_SIZE,
		TRUN_SAMPLE_FLAGS,
		TRUN_SAMPLE_CTO,
	]
	.iter()
	.filter(|flag| flags & **flag != 0)
	.count()
		* 4;
	// 壊れた sample_count で大きな領域を取らないよう、先に中身に収まるか確かめる
	if per_sample.checked_mul(count).ok_or("trun too large")? > reader.remaining() {
		return Err("trun sample table truncated");
	}
	let mut sample_sizes = Vec::with_capacity(count);
	let mut sample_durations = Vec::with_capacity(count);
	for _ in 0..count {
		let duration = if flags & TRUN_SAMPLE_DURATION != 0 {
			reader.u32()?
		} else {
			defaults.duration
		};
		let size = if flags & TRUN_SAMPLE_SIZE != 0 {
			reader.u32()?
		} else {
			defaults.size
		};
		if flags & TRUN_SAMPLE_FLAGS != 0 {
			reader.u32()?;
		}
		if flags & TRUN_SAMPLE_CTO != 0 {
			reader.u32()?;
		}
		if duration == 0 || size == 0 {
			return Err("sample duration or size is 0");
		}
		sample_durations.push(duration);
		sample_sizes.push(size);
	}
	let payload_start = u64::try_from(
		i64::try_from(moof_offset).map_err(|_| "moof offset too large")? + data_offset,
	)
	.map_err(|_| "negative data_offset")?;
	let payload_len = sample_sizes
		.iter()
		.try_fold(0u64, |total, &size| total.checked_add(u64::from(size)))
		.ok_or("payload too large")?;
	Ok(FragmentInfo {
		payload_start,
		payload_len,
		sample_sizes,
		sample_durations,
		parts: vec![PayloadPart {
			start: payload_start,
			len: payload_len,
		}],
	})
}

/// 箱を書き出す器。開いた箱の大きさは閉じるときに書き込む。
struct BoxWriter {
	buf: Vec<u8>,
	open: Vec<usize>,
}

impl BoxWriter {
	/// 空の器を作る。
	///
	/// # 呼び出し例
	/// `let mut w = BoxWriter::with_capacity(1024);`
	fn with_capacity(capacity: usize) -> Self {
		Self {
			buf: Vec::with_capacity(capacity),
			open: Vec::new(),
		}
	}

	/// 箱を開く。大きさの欄は `end` で埋める。
	///
	/// # 呼び出し例
	/// `w.begin(MOOV);`
	fn begin(&mut self, kind: &Kind) {
		self.open.push(self.buf.len());
		self.buf.extend_from_slice(&[0u8; 4]);
		self.buf.extend_from_slice(kind);
	}

	/// 完全な箱を版と旗を付けて開く。
	///
	/// # 呼び出し例
	/// `w.begin_full(STTS, 0, 0);`
	fn begin_full(&mut self, kind: &Kind, version: u8, flags: u32) {
		self.begin(kind);
		self.u32((u32::from(version) << VERSION_SHIFT) | (flags & FLAGS_MASK));
	}

	/// 最後に開いた箱を閉じ、大きさを書き込む。
	///
	/// # エラー
	/// 開いた箱が無い、または大きさが 32 ビットに収まらないとき。
	///
	/// # 呼び出し例
	/// `w.end()?;`
	fn end(&mut self) -> Result<(), HlsError> {
		let start = self
			.open
			.pop()
			.ok_or(HlsError::UnexpectedShape("unbalanced box writer"))?;
		let size = u32::try_from(self.buf.len() - start)
			.map_err(|_| HlsError::UnexpectedShape("box too large"))?;
		self.buf[start..start + 4].copy_from_slice(&size.to_be_bytes());
		Ok(())
	}

	/// 32 ビットの整数を書く。
	///
	/// # 呼び出し例
	/// `w.u32(1);`
	fn u32(&mut self, value: u32) {
		self.buf.extend_from_slice(&value.to_be_bytes());
	}

	/// 64 ビットの整数を書く。
	///
	/// # 呼び出し例
	/// `w.u64(0);`
	fn u64(&mut self, value: u64) {
		self.buf.extend_from_slice(&value.to_be_bytes());
	}

	/// バイト列をそのまま書く。
	///
	/// # 呼び出し例
	/// `w.bytes(raw.bytes);`
	fn bytes(&mut self, bytes: &[u8]) {
		self.buf.extend_from_slice(bytes);
	}
}

/// 組み直しで使う合計。
struct Totals {
	/// 全サンプルの長さの合計 (`mdhd` の時間の単位)
	media_duration: u64,
	/// 全体の長さ (`mvhd` の時間の単位)
	movie_duration: u64,
}

/// `ftyp` + 断片化していない `moov` + `mdat` の見出し (16 バイト、64 ビットの大きさ) を作る。
///
/// - 初期化の `moov` から `mvex` と `edts` を外し、`stbl` を作り直す (`stsd` は初期化のものを写す)
/// - `stts` は長さの連長、`stsz` はサンプルごとの大きさ、`stsc` は 1 断片を 1 チャンクとしてサンプル数が変わる所だけ、
///   `co64` は各断片の中身が仮想のファイルのどこに来るか
/// - `mvhd`・`tkhd`・`mdhd` は長さを合計にして版 1 (64 ビット) で書く
/// - 戻り値の後ろに `fragments` の順で各断片の中身を並べたものが 1 つの MP4 になる
///
/// # 引数
/// - `init`: 初期化の断片から読んだ情報
/// - `fragments`: 各断片から読んだ情報 (一覧の順)
///
/// # 戻り値
/// 仮想のファイルの先頭 (`ftyp` + `moov` + `mdat` の見出し)
///
/// # エラー
/// 断片が 0 個、サンプルの数の合計が `MAX_TOTAL_SAMPLES` を超える、サンプルの数や大きさが MP4 の欄に収まらない、
/// 初期化の `moov` が読めないとき `HlsError::UnexpectedShape`。
///
/// # 呼び出し例
/// ```ignore
/// let head = remux_head(&init, &fragments)?;
/// ```
pub fn remux_head(init: &InitInfo, fragments: &[FragmentInfo]) -> Result<Bytes, HlsError> {
	if fragments.is_empty() {
		return Err(HlsError::UnexpectedShape("no fragments"));
	}
	let too_large = || HlsError::UnexpectedShape("fragments too large");
	let media_duration = fragments
		.iter()
		.flat_map(|f| f.sample_durations.iter())
		.try_fold(0u64, |total, &d| total.checked_add(u64::from(d)))
		.ok_or_else(too_large)?;
	let movie_duration = u64::try_from(
		u128::from(media_duration) * u128::from(init.movie_timescale)
			/ u128::from(init.media_timescale),
	)
	.map_err(|_| HlsError::UnexpectedShape("duration too large"))?;
	let totals = Totals {
		media_duration,
		movie_duration,
	};
	let sample_count = fragments
		.iter()
		.try_fold(0usize, |total, f| total.checked_add(f.sample_sizes.len()))
		.ok_or_else(too_large)?;
	// 確保の前に合計を抑える (目録を作る側でも確かめるが、直接呼ばれたときの守り)
	if sample_count > MAX_TOTAL_SAMPLES {
		return Err(HlsError::UnexpectedShape(TOO_MANY_TOTAL_SAMPLES));
	}
	// 主に stsz (サンプルごとに 1 項目) と co64 (断片ごとに 1 項目) の分。見積もりなので飽和でよい
	let capacity = (init.ftyp.len() + init.moov.len())
		.saturating_add(sample_count.saturating_mul(STSZ_ENTRY_LEN))
		.saturating_add(fragments.len().saturating_mul(CO64_ENTRY_LEN));
	let mut writer = BoxWriter::with_capacity(capacity);
	writer.bytes(&init.ftyp);
	let co64_entries = write_moov(&mut writer, init, fragments, &totals).map_err(|e| match e {
		RemuxError::Shape(reason) => HlsError::UnexpectedShape(reason),
		RemuxError::Hls(error) => error,
	})?;
	let payload_total = fragments
		.iter()
		.try_fold(0u64, |total, f| total.checked_add(f.payload_len))
		.ok_or_else(too_large)?;
	let mdat_size = (LARGE_HEADER_LEN as u64)
		.checked_add(payload_total)
		.ok_or(HlsError::UnexpectedShape("payload too large"))?;
	writer.u32(SIZE_IS_LARGE);
	writer.bytes(MDAT);
	writer.u64(mdat_size);
	// co64 の各項目は中身の先頭からの位置で書いてあるので、見出しの長さを足して仮想のファイルの位置にする
	let base = writer.buf.len() as u64;
	for index in 0..fragments.len() {
		let at = co64_entries + index * CO64_ENTRY_LEN;
		let mut bytes = [0u8; CO64_ENTRY_LEN];
		bytes.copy_from_slice(&writer.buf[at..at + CO64_ENTRY_LEN]);
		let absolute = u64::from_be_bytes(bytes)
			.checked_add(base)
			.ok_or(HlsError::UnexpectedShape("payload too large"))?;
		writer.buf[at..at + CO64_ENTRY_LEN].copy_from_slice(&absolute.to_be_bytes());
	}
	Ok(Bytes::from(writer.buf))
}

/// 組み直しの途中の失敗。読み取りの理由と、書き出しの失敗を分ける。
enum RemuxError {
	Shape(&'static str),
	Hls(HlsError),
}

impl From<&'static str> for RemuxError {
	/// 読み取りの理由から作る。
	fn from(reason: &'static str) -> Self {
		Self::Shape(reason)
	}
}

impl From<HlsError> for RemuxError {
	/// 書き出しの失敗から作る。
	fn from(error: HlsError) -> Self {
		Self::Hls(error)
	}
}

/// 組み直した `moov` を書く。
///
/// # 引数
/// - `writer`: 書き出しの器
/// - `init`: 初期化の断片から読んだ情報
/// - `fragments`: 各断片から読んだ情報
/// - `totals`: 長さの合計
///
/// # 戻り値
/// `co64` の最初の項目の `writer` の中の位置 (後で仮想のファイルの位置に直すため)
///
/// # エラー
/// 初期化の `moov` が読めない、箱が大きすぎるとき。
///
/// # 呼び出し例
/// `let co64_at = write_moov(&mut w, init, fragments, &totals)?;`
fn write_moov(
	writer: &mut BoxWriter,
	init: &InitInfo,
	fragments: &[FragmentInfo],
	totals: &Totals,
) -> Result<usize, RemuxError> {
	let moov = only(&read_boxes(&init.moov)?, MOOV, "expected one moov")?;
	let mut co64_at = None;
	writer.begin(MOOV);
	for child in read_boxes(moov.body())? {
		match &child.kind {
			MVHD => write_time_header(writer, child, totals.movie_duration, 0)?,
			MVEX => {}
			TRAK => {
				writer.begin(TRAK);
				for trak_child in read_boxes(child.body())? {
					match &trak_child.kind {
						TKHD => write_time_header(
							writer,
							trak_child,
							totals.movie_duration,
							TKHD_RESERVED_LEN,
						)?,
						EDTS => {}
						MDIA => co64_at = Some(write_mdia(writer, trak_child, fragments, totals)?),
						_ => writer.bytes(trak_child.bytes),
					}
				}
				writer.end()?;
			}
			_ => writer.bytes(child.bytes),
		}
	}
	writer.end()?;
	co64_at.ok_or(RemuxError::Shape("expected one mdia"))
}

/// `mdia` を、`mdhd` の長さを合計にし、`stbl` を作り直して書く。
///
/// # 引数
/// - `writer`: 書き出しの器
/// - `mdia`: 初期化の `mdia`
/// - `fragments`: 各断片から読んだ情報
/// - `totals`: 長さの合計
///
/// # 戻り値
/// `co64` の最初の項目の位置
///
/// # エラー
/// 中の箱が読めない、`minf` か `stbl` が無いとき。
///
/// # 呼び出し例
/// `let co64_at = write_mdia(w, mdia, fragments, totals)?;`
fn write_mdia(
	writer: &mut BoxWriter,
	mdia: RawBox<'_>,
	fragments: &[FragmentInfo],
	totals: &Totals,
) -> Result<usize, RemuxError> {
	let mut co64_at = None;
	writer.begin(MDIA);
	for child in read_boxes(mdia.body())? {
		match &child.kind {
			MDHD => write_time_header(writer, child, totals.media_duration, 0)?,
			MINF => {
				writer.begin(MINF);
				for minf_child in read_boxes(child.body())? {
					if &minf_child.kind == STBL {
						co64_at = Some(write_stbl(writer, minf_child, fragments)?);
					} else {
						writer.bytes(minf_child.bytes);
					}
				}
				writer.end()?;
			}
			_ => writer.bytes(child.bytes),
		}
	}
	writer.end()?;
	co64_at.ok_or(RemuxError::Shape("expected one stbl"))
}

/// `mvhd`・`tkhd`・`mdhd` を、長さを `duration` にして版 1 で書く。
///
/// - 版 0 の中身: 作成の時刻 (4)、変更の時刻 (4)、32 ビットの欄 (4)、[予約 (tkhd だけ 4)]、長さ (4)、残り
/// - 版 1 の中身: 作成の時刻 (8)、変更の時刻 (8)、32 ビットの欄 (4)、[予約]、長さ (8)、残り
///
/// # 引数
/// - `writer`: 書き出しの器
/// - `raw`: 初期化の箱
/// - `duration`: 書き込む長さ
/// - `reserved_len`: 32 ビットの欄と長さの間の予約の大きさ (`tkhd` は 4、ほかは 0)
///
/// # エラー
/// 版が 0 と 1 以外、中身が足りないとき。
///
/// # 呼び出し例
/// `write_time_header(w, mvhd, 1000, 0)?;`
fn write_time_header(
	writer: &mut BoxWriter,
	raw: RawBox<'_>,
	duration: u64,
	reserved_len: usize,
) -> Result<(), RemuxError> {
	let mut reader = ByteReader::new(raw.body());
	let (version, flags) = full_header(&mut reader)?;
	if version > 1 {
		return Err(RemuxError::Shape("unsupported header version"));
	}
	let created = reader.versioned(version)?;
	let modified = reader.versioned(version)?;
	let field = reader.take(TIME_FIELD_LEN + reserved_len)?;
	reader.versioned(version)?;
	writer.begin_full(&raw.kind, 1, flags);
	writer.u64(created);
	writer.u64(modified);
	writer.bytes(field);
	writer.u64(duration);
	writer.bytes(reader.rest());
	writer.end()?;
	Ok(())
}

/// サンプルの表をすべて持つ `stbl` を書く。
///
/// # 引数
/// - `writer`: 書き出しの器
/// - `stbl`: 初期化の `stbl` (`stsd` だけを写す)
/// - `fragments`: 各断片から読んだ情報
///
/// # 戻り値
/// `co64` の最初の項目の位置。項目は中身の先頭からの位置で書く
///
/// # エラー
/// `stsd` が無い、項目の数が 32 ビットに収まらないとき。
///
/// # 呼び出し例
/// `let co64_at = write_stbl(w, stbl, fragments)?;`
fn write_stbl(
	writer: &mut BoxWriter,
	stbl: RawBox<'_>,
	fragments: &[FragmentInfo],
) -> Result<usize, RemuxError> {
	let count32 = |n: usize| u32::try_from(n).map_err(|_| RemuxError::Shape("too many samples"));
	let stsd = only(&read_boxes(stbl.body())?, STSD, "expected one stsd")?;
	writer.begin(STBL);
	writer.bytes(stsd.bytes);

	// stts: (サンプル数, 長さ) の連長
	let mut runs: Vec<(u32, u32)> = Vec::new();
	for &duration in fragments.iter().flat_map(|f| f.sample_durations.iter()) {
		match runs.last_mut() {
			Some((count, last)) if *last == duration => {
				*count = count
					.checked_add(1)
					.ok_or(RemuxError::Shape("too many samples"))?;
			}
			_ => runs.push((1, duration)),
		}
	}
	writer.begin_full(STTS, 0, 0);
	writer.u32(count32(runs.len())?);
	for (count, duration) in &runs {
		writer.u32(*count);
		writer.u32(*duration);
	}
	writer.end()?;

	// stsc: (最初のチャンクの番号 (1 始まり), チャンクのサンプル数, サンプルの説明の番号)。数が変わる所だけ
	let mut chunks: Vec<(u32, u32)> = Vec::new();
	for (index, fragment) in fragments.iter().enumerate() {
		let samples = count32(fragment.sample_sizes.len())?;
		if chunks.last().map(|(_, last)| *last) != Some(samples) {
			chunks.push((count32(index + 1)?, samples));
		}
	}
	writer.begin_full(STSC, 0, 0);
	writer.u32(count32(chunks.len())?);
	for (first, samples) in &chunks {
		writer.u32(*first);
		writer.u32(*samples);
		writer.u32(SAMPLE_DESCRIPTION_INDEX);
	}
	writer.end()?;

	// stsz: 大きさはサンプルごと (sample_size = 0)
	let sample_count = fragments
		.iter()
		.try_fold(0usize, |total, f| total.checked_add(f.sample_sizes.len()))
		.ok_or(RemuxError::Shape("too many samples"))?;
	writer.begin_full(STSZ, 0, 0);
	writer.u32(0);
	writer.u32(count32(sample_count)?);
	for &size in fragments.iter().flat_map(|f| f.sample_sizes.iter()) {
		writer.u32(size);
	}
	writer.end()?;

	// co64: 1 断片を 1 チャンクとし、中身の先頭からの位置を書く (呼び出し側が見出しの長さを足す)
	writer.begin_full(CO64, 0, 0);
	writer.u32(count32(fragments.len())?);
	let co64_at = writer.buf.len();
	let mut offset = 0u64;
	for fragment in fragments {
		writer.u64(offset);
		offset = offset
			.checked_add(fragment.payload_len)
			.ok_or(RemuxError::Shape("payload too large"))?;
	}
	writer.end()?;

	writer.end()?;
	Ok(co64_at)
}
