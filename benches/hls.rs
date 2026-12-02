//! HLS の MP4 の読み取り・組み直し・復号・一覧の解析のベンチ。
//!
//! - 入力は試験の補助 (`tests/support/fmp4.rs`) で合成する。ネットワークは使わない
//! - 組み立ては計測の外で行う

#[path = "../tests/support/fmp4.rs"]
mod fmp4;

use std::hint::black_box;

use aes::cipher::{block_padding::Pkcs7, BlockModeEncrypt, KeyIvInit};
use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use url::Url;
use watapachi_bot::audio::hls::{
	parse_fragment, parse_init, parse_playlist, remux_head, Encryption, HostPolicy, KeyIv,
	SegmentCipher, AES_BLOCK_BYTES, AES_KEY_BYTES,
};

/// 初期化の断片の時間の単位。
const TIMESCALE: u32 = 48_000;
/// 読み取りのベンチの断片のサンプルの数。
const PARSE_SAMPLES: usize = 430;
/// 組み直しのベンチの断片の数。
const REMUX_FRAGMENTS: usize = 2000;
/// 組み直しのベンチの断片 1 つのサンプルの数。
const REMUX_SAMPLES: usize = 100;
/// 復号のベンチの平文の大きさ (バイト)。
const DECRYPT_BYTES: usize = 100 * 1024;
/// 一覧のベンチの断片の数。
const PLAYLIST_SEGMENTS: usize = 10_000;
/// 一覧の断片の数の上限 (ベンチの一覧より大きくする)。
const PLAYLIST_MAX_SEGMENTS: u32 = 20_000;
/// 試験用の鍵。
const KEY: [u8; AES_KEY_BYTES] = [7; AES_KEY_BYTES];
/// 試験用の IV。
const IV: [u8; AES_BLOCK_BYTES] = [9; AES_BLOCK_BYTES];
/// 一覧の URL の土台。
const PLAYLIST_BASE: &str = "https://media.example.test/a/playlist.m3u8";
/// 一覧の許可のホスト。
const PLAYLIST_HOST: &str = "media.example.test";

/// サンプルの大きさ (100 から 399 まで巡る)。
fn sizes(count: usize) -> Vec<u32> {
	(0..count as u32).map(|i| 100 + (i * 37) % 300).collect()
}

/// 断片の読み取り (`parse_fragment`) を計測する。
fn bench_parse_fragment(c: &mut Criterion) {
	let init = parse_init(&fmp4::init(&fmp4::InitSpec::audio(TIMESCALE))).unwrap();
	let bytes = fmp4::fragment(&fmp4::FragmentSpec::new(sizes(PARSE_SAMPLES), None));
	c.bench_function("parse_fragment_430_samples", |b| {
		b.iter(|| parse_fragment(black_box(&bytes), black_box(&init)).unwrap())
	});
}

/// 先頭の組み直し (`remux_head`) を計測する。
fn bench_remux_head(c: &mut Criterion) {
	let init = parse_init(&fmp4::init(&fmp4::InitSpec::audio(TIMESCALE))).unwrap();
	let bytes = fmp4::fragment(&fmp4::FragmentSpec::new(sizes(REMUX_SAMPLES), None));
	let one = parse_fragment(&bytes, &init).unwrap();
	let fragments = vec![one; REMUX_FRAGMENTS];
	c.bench_function("remux_head_2000_fragments", |b| {
		b.iter(|| remux_head(black_box(&init), black_box(&fragments)).unwrap())
	});
}

/// 断片の丸ごとの復号 (`decrypt_whole`) を計測する。
fn bench_decrypt(c: &mut Criterion) {
	let plain = vec![0xA5u8; DECRYPT_BYTES];
	let cipher_text = cbc::Encryptor::<aes::Aes128>::new(&KEY.into(), &IV.into())
		.encrypt_padded_vec::<Pkcs7>(&plain);
	let cipher = SegmentCipher::new(KEY, KeyIv::Explicit(IV), 0);
	let mut group = c.benchmark_group("decrypt");
	group.throughput(Throughput::Bytes(cipher_text.len() as u64));
	group.bench_function("decrypt_whole_100kb", |b| {
		b.iter(|| {
			cipher
				.decrypt_whole(black_box(0), black_box(&cipher_text))
				.unwrap()
		})
	});
	group.finish();
}

/// 一覧の解析 (`parse_playlist`) を計測する。
fn bench_parse_playlist(c: &mut Criterion) {
	let mut text = String::from(
		"#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:0\n\
		 #EXT-X-PLAYLIST-TYPE:VOD\n#EXT-X-MAP:URI=\"init.mp4\"\n",
	);
	for i in 0..PLAYLIST_SEGMENTS {
		text.push_str(&format!("#EXTINF:1.996916,\nseg{i:05}.m4s\n"));
	}
	text.push_str("#EXT-X-ENDLIST\n");
	let base = Url::parse(PLAYLIST_BASE).unwrap();
	let policy = HostPolicy::new(vec![PLAYLIST_HOST.to_owned()], true);
	c.bench_function("parse_playlist_10000_segments", |b| {
		b.iter(|| {
			parse_playlist(
				black_box(&text),
				black_box(&base),
				black_box(&policy),
				PLAYLIST_MAX_SEGMENTS,
				Encryption::Reject,
			)
			.unwrap()
		})
	});
}

criterion_group!(
	benches,
	bench_parse_fragment,
	bench_remux_head,
	bench_decrypt,
	bench_parse_playlist
);
criterion_main!(benches);
