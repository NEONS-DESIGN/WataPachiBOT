//! HLS の一覧の読み取りと断片の目録の試験。
//!
//! - 断片は ffmpeg で作った合成の正弦波 (`tests/fixtures/hls/`)。外部のネットワークは使わない
//! - 試験の配信は 127.0.0.1 の http で動くため、許可の判定は http を許す設定にする

#[path = "support/hls_server.rs"]
mod hls_server;

use std::io::Cursor;
use std::path::PathBuf;
use std::time::Duration;

use hls_server::{HlsServer, TEST_HOST};
use reqwest::StatusCode;
use symphonia::core::codecs::audio::{AudioDecoder, AudioDecoderOptions};
use symphonia::core::codecs::CodecParameters;
use symphonia::core::formats::probe::Hint;
use symphonia::core::formats::{FormatOptions, FormatReader, TrackType};
use symphonia::core::io::{MediaSourceStream, MediaSourceStreamOptions};
use symphonia::core::meta::MetadataOptions;
use url::Url;
use watapachi_bot::audio::hls::{
	build_index, expires_of, fetch_key, fetch_playlist, parse_fragment, parse_fragment_parts,
	parse_init, parse_playlist, remux_head, Encryption, FragmentError, FragmentInfo, HlsError,
	HlsIndex, HostPolicy, InitInfo, KeyIv, PayloadPart, SegmentCipher,
};
use watapachi_bot::config::{HlsSourceConfig, SoundCloudConfig};
use watapachi_bot::domain::{ResolveError, ResolveErrorCode};

/// 試験の断片の置き場所。
fn fixture_dir() -> PathBuf {
	PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/hls")
}

/// 試験の断片のファイルを読む。
fn fixture_file(name: &str) -> Vec<u8> {
	std::fs::read(fixture_dir().join(name)).unwrap()
}

/// 試験の断片の置き場所 (`HlsServer::start_fixture` に渡す形)。
fn fixture_path() -> String {
	fixture_dir().to_string_lossy().into_owned()
}

/// 転送をたどらない、ring の暗号プロバイダを入れたクライアント。
fn client() -> reqwest::Client {
	// 別の試験が先に入れていれば Err が返るが、入っていることに変わりはない
	let _ = rustls::crypto::ring::default_provider().install_default();
	reqwest::Client::builder()
		.redirect(reqwest::redirect::Policy::none())
		.build()
		.unwrap()
}

/// 試験の配信を許す設定。
fn config(header_bytes: u32, index_concurrency: u32) -> HlsSourceConfig {
	HlsSourceConfig::from(&SoundCloudConfig {
		segment_hosts: vec![TEST_HOST.to_owned()],
		header_bytes,
		index_concurrency,
		..SoundCloudConfig::default()
	})
}

/// 試験の初期化の断片を読む。
fn fixture_init() -> InitInfo {
	parse_init(&fixture_file("init.mp4")).unwrap()
}

/// 本番の既定のホストの一覧の URL と判定。
fn production_base() -> (Url, HostPolicy) {
	let base =
		Url::parse("https://playback.media-streaming.soundcloud.cloud/a/playlist.m3u8").unwrap();
	let policy = HostPolicy::new(
		vec!["playback.media-streaming.soundcloud.cloud".into()],
		true,
	);
	(base, policy)
}

#[test]
fn rejects_unsafe_or_unsupported_playlists() {
	let (base, policy) = production_base();
	let ok = include_str!("fixtures/hls/playlist.m3u8");
	let n = ok.matches("#EXTINF").count() as u32;
	let parsed = parse_playlist(ok, &base, &policy, 2000, Encryption::Reject).unwrap();
	assert_eq!(parsed.segments().len() as u32, n);
	assert_eq!(
		parsed.init_url().as_str(),
		"https://playback.media-streaming.soundcloud.cloud/a/init.mp4"
	);
	assert_eq!(
		parsed.segments()[0].url().as_str(),
		"https://playback.media-streaming.soundcloud.cloud/a/seg000.m4s"
	);
	assert_eq!(
		parsed.segments()[0].duration(),
		Duration::from_secs_f64(2.020136)
	);
	let cases = [
		(
			ok.replace("#EXT-X-PLAYLIST-TYPE:VOD", "")
				.replace("#EXT-X-ENDLIST", ""),
			HlsError::NotVod,
		),
		(
			ok.replace("#EXT-X-MAP", "#EXT-X-NOPE"),
			HlsError::MissingMap,
		),
		(
			ok.replacen("#EXTINF", "#EXT-X-KEY:METHOD=AES-128,URI=\"k\"\n#EXTINF", 1),
			HlsError::Encrypted,
		),
		(
			ok.replacen("#EXTINF", "#EXT-X-BYTERANGE:100@0\n#EXTINF", 1),
			HlsError::ByteRange,
		),
		(
			ok.replacen("seg000.m4s", "https://evil.example/seg000.m4s", 1),
			HlsError::HostNotAllowed,
		),
		(
			ok.replacen(
				"seg000.m4s",
				"http://playback.media-streaming.soundcloud.cloud/a/seg000.m4s",
				1,
			),
			HlsError::HostNotAllowed,
		),
		(
			ok.replace("init.mp4", "https://evil.example/init.mp4"),
			HlsError::HostNotAllowed,
		),
		(ok.replacen("#EXTM3U", "", 1), HlsError::BadHeader),
	];
	for (text, expected) in cases {
		assert_eq!(
			parse_playlist(&text, &base, &policy, 2000, Encryption::Reject).unwrap_err(),
			expected
		);
	}
	assert_eq!(
		parse_playlist(ok, &base, &policy, n - 1, Encryption::Reject).unwrap_err(),
		HlsError::TooManySegments
	);
	assert!(parse_playlist(
		&ok.replacen("#EXTINF", "#EXT-X-KEY:METHOD=NONE\n#EXTINF", 1),
		&base,
		&policy,
		2000,
		Encryption::Reject
	)
	.is_ok());
	// EXT-X-ENDLIST だけでも VOD として受ける
	assert!(parse_playlist(
		&ok.replace("#EXT-X-PLAYLIST-TYPE:VOD", ""),
		&base,
		&policy,
		2000,
		Encryption::Reject
	)
	.is_ok());
}

#[test]
fn host_policy_matches_lowercased_host_exactly() {
	let policy = HostPolicy::new(vec!["Playback.Example.com".into()], true);
	let allowed = |url: &str| policy.allows(&Url::parse(url).unwrap());
	assert!(allowed("https://playback.example.com/a"));
	assert!(allowed("https://PLAYBACK.example.COM/a"));
	assert!(!allowed("http://playback.example.com/a"));
	assert!(!allowed("https://playback.example.com:8443/a"));
	assert!(!allowed("https://user@playback.example.com/a"));
	assert!(!allowed("https://evil.playback.example.com/a"));
	assert!(!allowed("https://playback.example.com.evil/a"));
	let http = HostPolicy::new(vec![TEST_HOST.into()], false);
	assert!(http.allows(&Url::parse("http://127.0.0.1:1234/a").unwrap()));
	assert!(!http.allows(&Url::parse("ftp://127.0.0.1/a").unwrap()));
}

#[test]
fn hls_errors_map_to_resolve_errors() {
	let code = |error: HlsError| match error.to_resolve_error() {
		Some(ResolveError::Worker { code, .. }) => Some(code),
		_ => None,
	};
	assert_eq!(code(HlsError::Encrypted), Some(ResolveErrorCode::Drm));
	assert_eq!(
		code(HlsError::TooManySegments),
		Some(ResolveErrorCode::TooLong)
	);
	for error in [
		HlsError::HostNotAllowed,
		HlsError::NotVod,
		HlsError::MissingMap,
		HlsError::ByteRange,
		HlsError::BadHeader,
		HlsError::Http(StatusCode::FOUND),
	] {
		assert_eq!(code(error), Some(ResolveErrorCode::UnsupportedUrl));
	}
	assert_eq!(
		code(HlsError::Http(StatusCode::FORBIDDEN)),
		Some(ResolveErrorCode::NotFound)
	);
	for error in [
		HlsError::Http(StatusCode::TOO_MANY_REQUESTS),
		HlsError::Http(StatusCode::BAD_GATEWAY),
		HlsError::Transport("reset".into()),
	] {
		assert_eq!(code(error), Some(ResolveErrorCode::Internal));
	}
	assert_eq!(
		HlsError::Timeout.to_resolve_error(),
		Some(ResolveError::Timeout)
	);
	assert_eq!(HlsError::UnexpectedShape("x").to_resolve_error(), None);
}

#[tokio::test]
async fn fetches_playlist_and_refuses_disallowed_hosts_without_request() {
	let server = HlsServer::start_fixture(&fixture_path(), Some(1_900_000_000)).await;
	let playlist = fetch_playlist(
		&client(),
		&server.playlist_url(),
		&server.policy(),
		2000,
		Duration::from_secs(5),
		None,
		Encryption::Reject,
	)
	.await
	.unwrap();
	assert_eq!(playlist, server.playlist());
	assert_eq!(
		playlist.segments()[0].url().query(),
		Some("expires=1900000000")
	);
	let strict = HostPolicy::new(vec![TEST_HOST.to_owned()], true);
	assert_eq!(
		fetch_playlist(
			&client(),
			&server.playlist_url(),
			&strict,
			2000,
			Duration::from_secs(5),
			None,
			Encryption::Reject
		)
		.await
		.unwrap_err(),
		HlsError::HostNotAllowed
	);
	assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn builds_index_with_remuxed_head_and_expiry() {
	let server = HlsServer::start_fixture(&fixture_path(), Some(1_900_000_000)).await;
	let index = build_index(&client(), server.playlist(), &config(4096, 16), None, None)
		.await
		.unwrap();
	assert_eq!(index.segments().len(), server.segment_count());
	assert_eq!(&index.head()[4..8], b"ftyp");
	assert_eq!(
		index.segments()[0].virtual_offset(),
		index.head().len() as u64
	);
	assert!(index
		.segments()
		.windows(2)
		.all(|w| w[0].virtual_offset() + w[0].payload_len() == w[1].virtual_offset()));
	let last = index.segments().last().unwrap();
	assert_eq!(
		index.total_len(),
		last.virtual_offset() + last.payload_len()
	);
	assert_eq!(index.expires_at(), Some(1_900_000_000));
	// 先頭の取得は初期化の断片 1 件と各断片 1 件だけ
	assert_eq!(server.requests().len(), index.segments().len() + 1);
	// 断片の全長と中身の位置が実物のファイルと合う
	for (i, segment) in index.segments().iter().enumerate() {
		let file = server.file(server.segment_path(i));
		assert_eq!(segment.file_len(), file.len() as u64);
		assert_eq!(
			segment.payload_start() + segment.payload_len(),
			file.len() as u64
		);
	}
	// 見出しの末尾は 64 ビットの大きさの mdat の見出し
	let mdat = &index.head()[index.head().len() - 16..];
	assert_eq!(&mdat[0..8], &[0, 0, 0, 1, b'm', b'd', b'a', b't']);
	let payload_total: u64 = index.segments().iter().map(|s| s.payload_len()).sum();
	assert_eq!(
		u64::from_be_bytes(mdat[8..16].try_into().unwrap()),
		16 + payload_total
	);
}

#[tokio::test]
async fn refetches_header_when_mdat_is_beyond_first_read() {
	let server = HlsServer::start_fixture(&fixture_path(), None).await;
	let small = build_index(&client(), server.playlist(), &config(64, 4), None, None)
		.await
		.unwrap();
	let small_requests = server.requests().len();
	let normal = build_index(&client(), server.playlist(), &config(4096, 4), None, None)
		.await
		.unwrap();
	assert_eq!(small.head(), normal.head());
	assert_eq!(small.segments(), normal.segments());
	assert_eq!(small.expires_at(), None);
	// 64 バイトでは mdat の見出しに届かないため、各断片で取り直しが起きる
	assert!(small_requests > server.segment_count() + 1);
	// 取り直しは前に取った位置の続きからで、同じ範囲を取り直さない
	for path in (0..server.segment_count()).map(|i| server.segment_path(i).to_owned()) {
		let mut ranges: Vec<(u64, u64)> = server
			.requests()
			.into_iter()
			.take(small_requests)
			.filter(|r| r.path == path)
			.filter_map(|r| r.range)
			.collect();
		ranges.sort();
		assert_eq!(ranges[0].0, 0);
		assert!(
			ranges.windows(2).all(|w| w[0].1 + 1 == w[1].0),
			"{path}: {ranges:?}"
		);
	}
}

/// 試験の断片を手元で並べた、組み直した仮想のファイルと、初期化 + 全断片をつないだものと、EXTINF の合計 (秒)。
fn fixture_both_layouts() -> (Vec<u8>, Vec<u8>, f64) {
	let (base, policy) = production_base();
	let text = String::from_utf8(fixture_file("playlist.m3u8")).unwrap();
	let playlist = parse_playlist(&text, &base, &policy, 2000, Encryption::Reject).unwrap();
	let extinf_total: f64 = playlist
		.segments()
		.iter()
		.map(|s| s.duration().as_secs_f64())
		.sum();
	let init_bytes = fixture_file("init.mp4");
	let init = parse_init(&init_bytes).unwrap();
	let files: Vec<Vec<u8>> = playlist
		.segments()
		.iter()
		.map(|s| fixture_file(s.url().path_segments().unwrap().next_back().unwrap()))
		.collect();
	let infos: Vec<_> = files
		.iter()
		.map(|file| parse_fragment(file, &init).unwrap())
		.collect();
	let mut remuxed = remux_head(&init, &infos).unwrap().to_vec();
	for (file, info) in files.iter().zip(&infos) {
		let start = info.payload_start as usize;
		remuxed.extend_from_slice(&file[start..start + info.payload_len as usize]);
	}
	let mut fragmented = init_bytes;
	for file in &files {
		fragmented.extend_from_slice(file);
	}
	(remuxed, fragmented, extinf_total)
}

/// メモリの上の MP4 を開き、読み取りと復号器とトラックの長さ (秒) を返す。
fn open(data: Vec<u8>) -> (Box<dyn FormatReader>, Box<dyn AudioDecoder>, Option<f64>) {
	let source = MediaSourceStream::new(
		Box::new(Cursor::new(data)),
		MediaSourceStreamOptions::default(),
	);
	let format = symphonia::default::get_probe()
		.probe(
			&Hint::new(),
			source,
			FormatOptions::default(),
			MetadataOptions::default(),
		)
		.unwrap();
	let track = format.default_track(TrackType::Audio).unwrap();
	let Some(CodecParameters::Audio(params)) = &track.codec_params else {
		panic!("音声のトラックがありません");
	};
	let decoder = symphonia::default::get_codecs()
		.make_audio_decoder(params, &AudioDecoderOptions::default())
		.unwrap();
	let seconds = track
		.time_base
		.zip(track.duration)
		.and_then(|(base, duration)| base.calc_duration(duration))
		.map(|time| time.as_secs_f64());
	(format, decoder, seconds)
}

/// 2 つの MP4 を頭から全部読み、パケットの数・時刻・中身と、復号した PCM が一致することを確かめる。
fn assert_decodes_identically(remuxed: &[u8], fragmented: &[u8], extinf_total: f64) {
	let (mut a, mut a_decoder, a_seconds) = open(remuxed.to_vec());
	let (mut b, mut b_decoder, _) = open(fragmented.to_vec());
	let seconds = a_seconds.expect("組み直した MP4 に長さがありません");
	assert!(
		(seconds - extinf_total).abs() < 0.01,
		"長さ {seconds} と EXTINF の合計 {extinf_total}"
	);
	let mut packets = 0usize;
	let mut a_pcm: Vec<f32> = Vec::new();
	let mut b_pcm: Vec<f32> = Vec::new();
	loop {
		match (a.next_packet().unwrap(), b.next_packet().unwrap()) {
			(Some(pa), Some(pb)) => {
				packets += 1;
				assert_eq!((pa.pts, pa.dur), (pb.pts, pb.dur), "パケット {packets}");
				assert_eq!(pa.data, pb.data, "パケット {packets}");
				a_pcm.clear();
				b_pcm.clear();
				a_decoder
					.decode(&pa)
					.unwrap()
					.copy_to_vec_interleaved::<f32>(&mut a_pcm);
				b_decoder
					.decode(&pb)
					.unwrap()
					.copy_to_vec_interleaved::<f32>(&mut b_pcm);
				assert_eq!(a_pcm, b_pcm, "パケット {packets} の PCM");
			}
			(None, None) => break,
			(a_left, b_left) => panic!(
				"パケットの数が違います ({packets} の後に 組み直し {} / 断片 {})",
				a_left.is_some(),
				b_left.is_some()
			),
		}
	}
	assert!(packets > 0);
}

#[test]
fn remuxed_file_decodes_identically_to_fragmented() {
	// 試験の断片を手元で並べた仮想のファイル (head + 各断片の中身) と、初期化 + 全断片をつないだもの
	// の両方を symphonia で全部復号し、パケットの数・時刻・PCM が一致し、長さが EXTINF の合計と 0.01 秒以内で合う
	let (remuxed, fragmented, extinf_total) = fixture_both_layouts();
	assert_decodes_identically(&remuxed, &fragmented, extinf_total);
}

/// 試験用の箱の木。`moof` と `traf` だけを入れ子として開く。
enum Node {
	Leaf(Vec<u8>),
	Container([u8; 4], Vec<Node>),
}

/// 箱の並びを木にする (試験の断片は 32 ビットの大きさだけを使う)。
fn parse_nodes(data: &[u8]) -> Vec<Node> {
	let mut nodes = Vec::new();
	let mut offset = 0;
	while offset < data.len() {
		let size = u32::from_be_bytes(data[offset..offset + 4].try_into().unwrap()) as usize;
		let kind: [u8; 4] = data[offset + 4..offset + 8].try_into().unwrap();
		let bytes = &data[offset..offset + size];
		if &kind == b"moof" || &kind == b"traf" {
			nodes.push(Node::Container(kind, parse_nodes(&bytes[8..])));
		} else {
			nodes.push(Node::Leaf(bytes.to_vec()));
		}
		offset += size;
	}
	nodes
}

/// 木を箱の並びに戻す。入れ子の大きさは書き直す。
fn serialize(nodes: &[Node]) -> Vec<u8> {
	let mut out = Vec::new();
	for node in nodes {
		match node {
			Node::Leaf(bytes) => out.extend_from_slice(bytes),
			Node::Container(kind, children) => {
				let body = serialize(children);
				out.extend_from_slice(&((body.len() + 8) as u32).to_be_bytes());
				out.extend_from_slice(kind);
				out.extend_from_slice(&body);
			}
		}
	}
	out
}

/// 木の中の `kind` の葉をすべて `edit` で書き換える。
fn edit_leaves(nodes: &mut [Node], kind: &[u8; 4], edit: &dyn Fn(&mut Vec<u8>)) {
	for node in nodes {
		match node {
			Node::Leaf(bytes) if &bytes[4..8] == kind => edit(bytes),
			Node::Leaf(_) => {}
			Node::Container(_, children) => edit_leaves(children, kind, edit),
		}
	}
}

/// `parent` の子のうち、最初の `kind` の箱を複製して並べる。
fn duplicate_child(nodes: &mut [Node], parent: &[u8; 4], kind: &[u8; 4]) {
	for node in nodes {
		if let Node::Container(this, children) = node {
			if this == parent {
				let position = children
					.iter()
					.position(|c| match c {
						Node::Leaf(bytes) => &bytes[4..8] == kind,
						Node::Container(k, _) => k == kind,
					})
					.unwrap();
				let copy = match &children[position] {
					Node::Leaf(bytes) => Node::Leaf(bytes.clone()),
					Node::Container(k, _) => Node::Container(
						*k,
						parse_nodes(&serialize(&children[position..=position])[8..]),
					),
				};
				children.insert(position + 1, copy);
				return;
			}
			duplicate_child(children, parent, kind);
		}
	}
}

/// 箱の版と旗の欄の旗を書き換える (版は残す)。
fn set_flags(bytes: &mut [u8], flags: u32) {
	let version = bytes[8];
	bytes[8..12].copy_from_slice(&((u32::from(version) << 24) | flags).to_be_bytes());
}

/// 箱の大きさの欄を今の長さに直す。
fn fix_size(bytes: &mut [u8]) {
	let size = bytes.len() as u32;
	bytes[0..4].copy_from_slice(&size.to_be_bytes());
}

/// 箱の旗を読む。
fn flags_of(bytes: &[u8]) -> u32 {
	u32::from_be_bytes(bytes[8..12].try_into().unwrap()) & 0x00FF_FFFF
}

/// 試験の断片の moof を書き換えた、想定の形から外れた断片と、断る理由。
fn broken_fragment_variants() -> Vec<(Vec<u8>, &'static str)> {
	let original = fixture_file("seg000.m4s");
	let variant = |change: &dyn Fn(&mut Vec<Node>)| {
		let mut nodes = parse_nodes(&original);
		change(&mut nodes);
		serialize(&nodes)
	};
	vec![
		// traf を 2 つ
		(
			variant(&|nodes| duplicate_child(nodes, b"moof", b"traf")),
			"expected one traf",
		),
		// trun を 2 つ
		(
			variant(&|nodes| duplicate_child(nodes, b"traf", b"trun")),
			"expected one trun",
		),
		// trun の data_offset を外す
		(
			variant(&|nodes| {
				edit_leaves(nodes, b"trun", &|bytes| {
					let flags = flags_of(bytes);
					set_flags(bytes, flags & !0x1);
					bytes.drain(16..20);
					fix_size(bytes);
				})
			}),
			"data_offset missing",
		),
		// tfhd に base_data_offset を足す
		(
			variant(&|nodes| {
				edit_leaves(nodes, b"tfhd", &|bytes| {
					let flags = flags_of(bytes);
					set_flags(bytes, flags | 0x1);
					bytes.splice(16..16, [0u8; 8]);
					fix_size(bytes);
				})
			}),
			"base_data_offset present",
		),
		// トラックの番号を変える
		(
			variant(&|nodes| {
				edit_leaves(nodes, b"tfhd", &|bytes| {
					bytes[12..16].copy_from_slice(&2u32.to_be_bytes());
				})
			}),
			"track id differs from init",
		),
		// サンプルの大きさの合計を mdat とずらす (最初のサンプルの大きさに 1 を足す)
		(
			variant(&|nodes| {
				edit_leaves(nodes, b"trun", &|bytes| {
					let size = u32::from_be_bytes(bytes[20..24].try_into().unwrap());
					bytes[20..24].copy_from_slice(&(size + 1).to_be_bytes());
				})
			}),
			"samples do not match mdat",
		),
	]
}

#[test]
fn unexpected_fragment_shapes_are_rejected() {
	let init = fixture_init();
	// 書き換えの道具そのものは断片を壊さない
	let original = fixture_file("seg000.m4s");
	assert_eq!(serialize(&parse_nodes(&original)), original);
	assert!(parse_fragment(&original, &init).is_ok());
	// 試験の断片の moof を書き換えて: traf を 2 つ、trun を 2 つ、data_offset を外す、base_data_offset を足す、
	// トラックの番号を変える、サンプルの大きさの合計を mdat とずらす。いずれも FragmentError::Unexpected
	for (broken, reason) in broken_fragment_variants() {
		assert_eq!(
			parse_fragment(&broken, &init),
			Err(FragmentError::Unexpected(reason))
		);
	}
}

#[test]
fn fragment_header_reports_bytes_needed_until_mdat() {
	let init = fixture_init();
	let original = fixture_file("seg000.m4s");
	let full = parse_fragment(&original, &init).unwrap();
	// 足りない間は大きくなる値を返し、その分を渡せば最後に読める
	let mut have = 1usize;
	let mut rounds = 0;
	let info = loop {
		match parse_fragment(&original[..have], &init) {
			Ok(info) => break info,
			Err(FragmentError::NeedMore(need)) => {
				assert!(need > have && need <= original.len());
				have = need;
			}
			Err(other) => panic!("{other:?}"),
		}
		rounds += 1;
		assert!(rounds < 16);
	};
	assert_eq!(info, full);
	// mdat の見出しの終わりちょうどまでで足りる
	assert_eq!(have as u64, full.payload_start);
}

#[test]
fn init_with_other_shapes_is_rejected() {
	let init = fixture_file("init.mp4");
	// moov が無い (ftyp だけ)
	assert!(matches!(
		parse_init(&init[..28]),
		Err(HlsError::UnexpectedShape(_))
	));
	// 途中で切れている
	assert!(matches!(
		parse_init(&init[..init.len() - 1]),
		Err(HlsError::UnexpectedShape(_))
	));
}

#[tokio::test]
async fn index_build_respects_timeout_and_never_follows_redirects() {
	let server = HlsServer::start_fixture(&fixture_path(), None).await;
	server.redirect_segment(3, "https://evil.example/x");
	assert!(matches!(
		build_index(&client(), server.playlist(), &config(4096, 16), None, None).await,
		Err(HlsError::Http(s)) if s.is_redirection()
	));
	assert!(server
		.requests()
		.iter()
		.all(|r| r.path.starts_with('/') && !r.path.contains("evil")));
	server.set_delay(Duration::from_secs(30));
	let mut slow = config(4096, 16);
	slow.index_timeout_secs = 1;
	assert_eq!(
		build_index(&client(), server.playlist(), &slow, None, None)
			.await
			.unwrap_err(),
		HlsError::Timeout
	);
}

/// 箱の中の 32 ビットの値を `at` に書き込む。
fn put_u32(bytes: &mut [u8], at: usize, value: u32) {
	bytes[at..at + 4].copy_from_slice(&value.to_be_bytes());
}

/// 箱の中の 32 ビットの値を `at` から読む。
fn get_u32(bytes: &[u8], at: usize) -> u32 {
	u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap())
}

/// 木の上の段の `kind` の箱の位置。
fn top_position(nodes: &[Node], kind: &[u8; 4]) -> usize {
	nodes
		.iter()
		.position(|node| match node {
			Node::Leaf(bytes) => &bytes[4..8] == kind,
			Node::Container(k, _) => k == kind,
		})
		.unwrap()
}

#[test]
fn oversized_sample_count_is_rejected_before_allocating() {
	// 最後の断片は trun にサンプルごとの欄が無く (旗 0x1)、表の大きさで数を抑えられない形
	let init = fixture_init();
	let original = fixture_file("seg015.m4s");
	assert!(parse_fragment(&original, &init).is_ok());
	let with_count = |count: u32| {
		let mut nodes = parse_nodes(&original);
		edit_leaves(&mut nodes, b"trun", &|bytes| put_u32(bytes, 12, count));
		serialize(&nodes)
	};
	for (count, reason) in [
		(0xFFFF_FFFF, "too many samples in fragment"),
		(1_000, "more samples than mdat bytes"),
		(2, "samples do not match mdat"),
	] {
		assert_eq!(
			parse_fragment(&with_count(count), &init),
			Err(FragmentError::Unexpected(reason)),
			"sample_count = {count}"
		);
	}
}

#[test]
fn trex_defaults_are_used_when_tfhd_has_none() {
	// 最後の断片 (長さも大きさも tfhd の既定値から取る) の tfhd から既定の長さと大きさを外し、
	// 同じ値を初期化の trex に書くと、元と同じに読める
	let original = fixture_file("seg015.m4s");
	let expected = parse_fragment(&original, &fixture_init()).unwrap();
	let mut nodes = parse_nodes(&original);
	edit_leaves(&mut nodes, b"tfhd", &|bytes| {
		let flags = flags_of(bytes);
		set_flags(bytes, flags & !0x18);
		bytes.drain(16..24);
		fix_size(bytes);
	});
	// moof が 8 バイト縮むので、moof からの data_offset も 8 減らす
	edit_leaves(&mut nodes, b"trun", &|bytes| {
		let offset = get_u32(bytes, 16);
		put_u32(bytes, 16, offset - 8);
	});
	let stripped = serialize(&nodes);
	// 初期化の trex の既定値は 0 のままなので、tfhd に無ければ読めない
	assert!(matches!(
		parse_fragment(&stripped, &fixture_init()),
		Err(FragmentError::Unexpected(_))
	));
	let mut init_bytes = fixture_file("init.mp4");
	let trex = init_bytes.windows(4).position(|w| w == b"trex").unwrap() - 4;
	// trex: 見出し (8)、版と旗 (4)、track_id (4)、既定の説明 (4)、既定の長さ (4)、既定の大きさ (4)
	put_u32(&mut init_bytes, trex + 20, expected.sample_durations[0]);
	put_u32(&mut init_bytes, trex + 24, expected.sample_sizes[0]);
	let init = parse_init(&init_bytes).unwrap();
	let info = parse_fragment(&stripped, &init).unwrap();
	assert_eq!(info.sample_durations, expected.sample_durations);
	assert_eq!(info.sample_sizes, expected.sample_sizes);
	assert_eq!(info.payload_start, expected.payload_start - 8);
}

#[test]
fn top_level_box_variants_have_expected_outcomes() {
	let init = fixture_init();
	let original = fixture_file("seg000.m4s");
	let expected = parse_fragment(&original, &init).unwrap();
	let variant = |change: &dyn Fn(&mut Vec<Node>)| {
		let mut nodes = parse_nodes(&original);
		change(&mut nodes);
		serialize(&nodes)
	};
	// styp を 64 ビットの大きさの見出しで書く: 中身が 8 バイト後ろへずれて読める
	let large_styp = variant(&|nodes| {
		let at = top_position(nodes, b"styp");
		let Node::Leaf(bytes) = &nodes[at] else {
			unreachable!()
		};
		let mut large = vec![0, 0, 0, 1];
		large.extend_from_slice(b"styp");
		large.extend_from_slice(&((bytes.len() + 8) as u64).to_be_bytes());
		large.extend_from_slice(&bytes[8..]);
		nodes[at] = Node::Leaf(large);
	});
	let info = parse_fragment(&large_styp, &init).unwrap();
	assert_eq!(info.payload_start, expected.payload_start + 8);
	assert_eq!(info.sample_sizes, expected.sample_sizes);
	// mdat を 64 ビットの大きさの見出しで書き、data_offset を 8 足す: 同じく読める
	let large_mdat = variant(&|nodes| {
		let at = top_position(nodes, b"mdat");
		let Node::Leaf(bytes) = &nodes[at] else {
			unreachable!()
		};
		let mut large = vec![0, 0, 0, 1];
		large.extend_from_slice(b"mdat");
		large.extend_from_slice(&((bytes.len() + 8) as u64).to_be_bytes());
		large.extend_from_slice(&bytes[8..]);
		nodes[at] = Node::Leaf(large);
		edit_leaves(nodes, b"trun", &|bytes| {
			let offset = get_u32(bytes, 16);
			put_u32(bytes, 16, offset + 8);
		});
	});
	let info = parse_fragment(&large_mdat, &init).unwrap();
	assert_eq!(info.payload_start, expected.payload_start + 8);
	assert_eq!(info.payload_len, expected.payload_len);
	// 大きさ 0 (ファイルの終わりまで) の箱は扱わない
	let zero_sidx = variant(&|nodes| {
		edit_leaves(nodes, b"sidx", &|bytes| put_u32(bytes, 0, 0));
	});
	assert_eq!(
		parse_fragment(&zero_sidx, &init),
		Err(FragmentError::Unexpected("box size 0 is not supported"))
	);
	// moof が 2 つ
	let two_moofs = variant(&|nodes| {
		let at = top_position(nodes, b"moof");
		let copy = parse_nodes(&serialize(&nodes[at..=at])).remove(0);
		nodes.insert(at + 1, copy);
	});
	assert_eq!(
		parse_fragment(&two_moofs, &init),
		Err(FragmentError::Unexpected("multiple moof"))
	);
	// mdat が moof より前
	let mdat_first = variant(&|nodes| {
		let at = top_position(nodes, b"mdat");
		let mdat = nodes.remove(at);
		nodes.insert(top_position(nodes, b"moof"), mdat);
	});
	assert_eq!(
		parse_fragment(&mdat_first, &init),
		Err(FragmentError::Unexpected("mdat before moof"))
	);
}

/// 断片 `first` の後ろに、断片 `second` の `moof` + `mdat` の組を足す。(足した断片, 足した組の `first` の中の位置)
fn doubled(first: &[u8], second: &[u8]) -> (Vec<u8>, u64) {
	let nodes = parse_nodes(second);
	let moof = top_position(&nodes, b"moof");
	let skipped = serialize(&nodes[..moof]).len() as u64;
	let mut out = first.to_vec();
	out.extend_from_slice(&serialize(&nodes[moof..]));
	(out, first.len() as u64 - skipped)
}

#[test]
fn parse_fragment_parts_joins_pairs() {
	let init = fixture_init();
	let first = fixture_file("seg000.m4s");
	let second = fixture_file("seg001.m4s");
	let a = parse_fragment(&first, &init).unwrap();
	let b = parse_fragment(&second, &init).unwrap();
	// 組が 1 つなら parse_fragment と同じ
	assert_eq!(parse_fragment_parts(&first, &init).unwrap(), a);
	let (data, shift) = doubled(&first, &second);
	let info = parse_fragment_parts(&data, &init).unwrap();
	assert_eq!(
		info.parts,
		vec![
			PayloadPart {
				start: a.payload_start,
				len: a.payload_len
			},
			PayloadPart {
				start: b.payload_start + shift,
				len: b.payload_len
			},
		]
	);
	assert_eq!(info.payload_start, a.payload_start);
	assert_eq!(info.payload_len, a.payload_len + b.payload_len);
	assert_eq!(info.sample_sizes, [a.sample_sizes, b.sample_sizes].concat());
	assert_eq!(
		info.sample_durations,
		[a.sample_durations, b.sample_durations].concat()
	);
}

#[test]
fn parse_fragment_parts_rejects_garbage_and_truncation() {
	let init = fixture_init();
	let (data, _) = doubled(&fixture_file("seg000.m4s"), &fixture_file("seg001.m4s"));
	// 最後の組の後ろの、箱の形のごみと形の無いごみ
	let mut free_box = data.clone();
	free_box.extend_from_slice(&[0, 0, 0, 12, b'f', b'r', b'e', b'e', 0, 0, 0, 0]);
	let mut junk = data.clone();
	junk.extend_from_slice(b"junk");
	for garbage in [free_box, junk] {
		assert_eq!(
			parse_fragment_parts(&garbage, &init),
			Err(FragmentError::Unexpected("trailing data after mdat"))
		);
	}
	assert_eq!(
		parse_fragment_parts(&data[..data.len() - 1], &init),
		Err(FragmentError::Unexpected("truncated fragment"))
	);
	assert_eq!(
		parse_fragment_parts(&[], &init),
		Err(FragmentError::Unexpected("truncated fragment"))
	);
}

/// 試験の一覧の最後の断片の名前。
fn last_segment_name() -> String {
	String::from_utf8(fixture_file("playlist.m3u8"))
		.unwrap()
		.lines()
		.rfind(|line| !line.is_empty() && !line.starts_with('#'))
		.unwrap()
		.to_owned()
}

#[tokio::test]
async fn encrypted_index_multiple_pairs_range_ignored() {
	// Range を無視する配信元 (200 で全体を返す) でも、読み切った本文から組をすべて読む
	let last = last_segment_name();
	let (data, _) = doubled(&fixture_file(&last), &fixture_file("seg000.m4s"));
	let overrides = [(last.as_str(), data)];
	let (ranged, _dir_a) = encrypted_server(&overrides).await;
	let expected = encrypted_index(&ranged, 4096).await.unwrap();
	let (server, _dir_b) = encrypted_server(&overrides).await;
	server.ignore_segment_ranges();
	let index = encrypted_index(&server, 4096).await.unwrap();
	assert_eq!(index.head(), expected.head());
	assert_eq!(layout(&index), layout(&expected));
	let n = index.segments().len();
	assert_eq!(
		index.segments()[n - 1].parts(),
		expected.segments()[n - 1].parts()
	);
	assert_eq!(index.segments()[n - 1].parts().len(), 2);
	assert_eq!(server.request_count(server.segment_path(n - 1)), 1);
}

/// 上限を超える大きな断片のサンプル 1 つの大きさ (サンプルの数の上限の内側で、全体が上限を超える値)。
const OVERSIZED_SAMPLE_BYTES: u32 = 84;

#[tokio::test]
async fn encrypted_single_pair_too_large_is_rejected() {
	// 組が 1 つで中身の終わりと全長が合う断片でも、全長が上限を超えれば全体を取る前に断る
	let last = last_segment_name();
	let mut nodes = parse_nodes(&fixture_file(&last));
	edit_leaves(&mut nodes, b"trun", &|bytes| {
		put_u32(bytes, 12, SAMPLES_PER_BIG_FRAGMENT)
	});
	edit_leaves(&mut nodes, b"tfhd", &|bytes| {
		put_u32(bytes, 20, OVERSIZED_SAMPLE_BYTES)
	});
	let mdat_len = (SAMPLES_PER_BIG_FRAGMENT * OVERSIZED_SAMPLE_BYTES) as usize;
	assert!(mdat_len > MAX_ENCRYPTED_SEGMENT_BYTES);
	let mdat = top_position(&nodes, b"mdat");
	let mut bytes = ((mdat_len + 8) as u32).to_be_bytes().to_vec();
	bytes.extend_from_slice(b"mdat");
	bytes.resize(8 + mdat_len, 0);
	nodes[mdat] = Node::Leaf(bytes);
	let (server, _dir) = encrypted_server(&[(last.as_str(), serialize(&nodes))]).await;
	assert_eq!(
		encrypted_index(&server, 4096).await.unwrap_err(),
		HlsError::UnexpectedShape("encrypted fragment too large")
	);
}

#[tokio::test]
async fn encrypted_index_rejects_garbage_after_pairs() {
	// 組の後ろにごみがある暗号化した断片は断る (`UnexpectedShape` は目録なしの入力へ回る)
	let last = last_segment_name();
	let (mut data, _) = doubled(&fixture_file(&last), &fixture_file("seg000.m4s"));
	data.extend_from_slice(b"junk");
	let (server, _dir) = encrypted_server(&[(last.as_str(), data)]).await;
	assert_eq!(
		encrypted_index(&server, 4096).await.unwrap_err(),
		HlsError::UnexpectedShape("trailing data after mdat")
	);
}

#[tokio::test]
async fn encrypted_index_reads_multiple_pairs() {
	// 暗号化した断片は、後ろに組が続けば全体を取って解き、組をすべて目録に入れる
	let last = last_segment_name();
	let (data, _) = doubled(&fixture_file(&last), &fixture_file("seg000.m4s"));
	let overrides = [(last.as_str(), data)];
	let plain = plain_server(&[]).await;
	let plain_index = build_index(&client(), plain.playlist(), &config(4096, 16), None, None)
		.await
		.unwrap();
	let (server, _dir) = encrypted_server(&overrides).await;
	let index = encrypted_index(&server, 4096).await.unwrap();
	let segments = index.segments();
	let plain_segments = plain_index.segments();
	let n = segments.len();
	// サンプルの表が増えて見出しが長くなる分だけ、中身の位置がずれる
	let shift = (index.head().len() - plain_index.head().len()) as u64;
	assert!(shift > 0, "サンプルの表が増える");
	let shifted: Vec<_> = layout(&plain_index)[..n - 1]
		.iter()
		.map(|&(start, len, offset, duration)| (start, len, offset + shift, duration))
		.collect();
	assert_eq!(layout(&index)[..n - 1], shifted[..]);
	let extra = parse_fragment(&fixture_file("seg000.m4s"), &fixture_init())
		.unwrap()
		.payload_len;
	assert_eq!(segments[n - 1].parts().len(), 2);
	assert_eq!(
		segments[n - 1].payload_len(),
		plain_segments[n - 1].payload_len() + extra
	);
	assert_eq!(index.total_len(), plain_index.total_len() + extra + shift);
}

#[tokio::test]
async fn rejects_trailing_data_after_mdat() {
	// 2 つ目の moof と mdat を後ろに足した断片は、先頭の組だけを目録に入れると音が落ちるため断る
	let server = HlsServer::start_fixture(&fixture_path(), None).await;
	let path = server.segment_path(2).to_owned();
	let mut doubled = server.file(&path).to_vec();
	let nodes = parse_nodes(&doubled);
	let moof = top_position(&nodes, b"moof");
	let second_pair = serialize(&nodes[moof..]);
	doubled.extend_from_slice(&second_pair);
	server.replace_file(&path, doubled);
	assert_eq!(
		build_index(&client(), server.playlist(), &config(4096, 16), None, None)
			.await
			.unwrap_err(),
		HlsError::UnexpectedShape("trailing data after mdat")
	);
}

#[tokio::test]
async fn refuses_fragment_header_beyond_cap() {
	// moof の前に 1.5MiB の free を置いた断片 (形としては正しい) は、見出しを上限まで読んで断る
	let server = HlsServer::start_fixture(&fixture_path(), None).await;
	let path = server.segment_path(1).to_owned();
	let mut nodes = parse_nodes(&server.file(&path));
	let filler_len = 3 * 512 * 1024;
	let mut free = ((filler_len + 8) as u32).to_be_bytes().to_vec();
	free.extend_from_slice(b"free");
	free.resize(filler_len + 8, 0);
	nodes.insert(top_position(&nodes, b"moof"), Node::Leaf(free));
	let padded = serialize(&nodes);
	assert!(parse_fragment(&padded, &fixture_init()).is_ok());
	server.replace_file(&path, padded);
	assert_eq!(
		build_index(&client(), server.playlist(), &config(4096, 16), None, None)
			.await
			.unwrap_err(),
		HlsError::UnexpectedShape("fragment header too large")
	);
	// 上限を超える範囲は要求しない
	assert!(server
		.requests()
		.iter()
		.filter_map(|r| r.range)
		.all(|(_, end)| end < 1024 * 1024));
}

#[tokio::test]
async fn debug_output_hides_signed_queries() {
	let server = HlsServer::start_fixture(&fixture_path(), Some(1_900_000_000)).await;
	let playlist = server.playlist();
	let index = build_index(&client(), playlist.clone(), &config(4096, 16), None, None)
		.await
		.unwrap();
	for text in [format!("{playlist:?}"), format!("{index:?}")] {
		assert!(!text.contains("expires="), "{text}");
		assert!(text.contains("/seg000.m4s?…"), "{text}");
	}
	assert!(format!("{index:?}").contains("head_len"));
}

/// 全断片のサンプルの数の合計の上限 (本体の `MAX_TOTAL_SAMPLES` と同じ値)。
const MAX_TOTAL_SAMPLES: usize = 4_000_000;
/// 合計の上限を超えたときの理由。
const TOO_MANY_TOTAL_SAMPLES: &str = "too many samples";
/// 合計の試験の 1 断片のサンプルの数 (断片ごとの上限 100,000 の内側)。
const SAMPLES_PER_BIG_FRAGMENT: u32 = 99_999;

/// 最後の試験の断片を、大きさ 1 のサンプルを `count` 個持つ断片に作り直す。
///
/// - `trun` のサンプルの数と、`tfhd` の既定の大きさ (16 バイト目からの長さの次の欄) を書き換え、
///   `mdat` の中身を `count` バイトにする。`moof` の大きさは変わらないため `data_offset` はそのまま
fn fragment_with_samples(count: u32) -> Vec<u8> {
	let original = fixture_file("seg015.m4s");
	let mut nodes = parse_nodes(&original);
	edit_leaves(&mut nodes, b"trun", &|bytes| put_u32(bytes, 12, count));
	edit_leaves(&mut nodes, b"tfhd", &|bytes| put_u32(bytes, 20, 1));
	let mdat = top_position(&nodes, b"mdat");
	let mut bytes = (count + 8).to_be_bytes().to_vec();
	bytes.extend_from_slice(b"mdat");
	bytes.resize(8 + count as usize, 0);
	nodes[mdat] = Node::Leaf(bytes);
	serialize(&nodes)
}

/// 初期化の断片と、同じ大きな断片を `segments` 回並べた一覧を置いた場所を作る。
fn big_fixture_dir(segments: usize) -> tempfile::TempDir {
	let dir = tempfile::tempdir().unwrap();
	std::fs::copy(fixture_dir().join("init.mp4"), dir.path().join("init.mp4")).unwrap();
	std::fs::write(
		dir.path().join("big.m4s"),
		fragment_with_samples(SAMPLES_PER_BIG_FRAGMENT),
	)
	.unwrap();
	let original = String::from_utf8(fixture_file("playlist.m3u8")).unwrap();
	let mut playlist: String = original
		.lines()
		.take_while(|line| !line.starts_with("#EXTINF"))
		.map(|line| {
			format!(
				"{line}
"
			)
		})
		.collect();
	for _ in 0..segments {
		playlist.push_str(
			"#EXTINF:2.000000,
big.m4s
",
		);
	}
	playlist.push_str(
		"#EXT-X-ENDLIST
",
	);
	std::fs::write(dir.path().join("playlist.m3u8"), playlist).unwrap();
	dir
}

/// 全断片のサンプルの数の合計が上限を超える一覧は、目録を作らずに `UnexpectedShape` で断ること。
///
/// - 断片ごとの上限の内側の断片でも、数が多いと表が大きくなるため合計でも抑える
/// - `UnexpectedShape` は予備の入力 (PipeInput) へ回す合図
#[tokio::test]
async fn total_sample_count_over_cap_is_rejected() {
	let big = fragment_with_samples(SAMPLES_PER_BIG_FRAGMENT);
	let info = parse_fragment(&big, &fixture_init()).unwrap();
	assert_eq!(info.sample_sizes.len(), SAMPLES_PER_BIG_FRAGMENT as usize);
	let per = SAMPLES_PER_BIG_FRAGMENT as usize;
	let under = MAX_TOTAL_SAMPLES / per;
	assert!(under * per <= MAX_TOTAL_SAMPLES && (under + 1) * per > MAX_TOTAL_SAMPLES);

	let dir = big_fixture_dir(under);
	let server = HlsServer::start_fixture(&dir.path().to_string_lossy(), None).await;
	let index = build_index(&client(), server.playlist(), &config(4096, 16), None, None)
		.await
		.expect("上限の内側の合計なら目録を作る");
	assert_eq!(index.segments().len(), under);

	let dir = big_fixture_dir(under + 1);
	let server = HlsServer::start_fixture(&dir.path().to_string_lossy(), None).await;
	let result = build_index(&client(), server.playlist(), &config(4096, 16), None, None).await;
	assert_eq!(
		result,
		Err(HlsError::UnexpectedShape(TOO_MANY_TOTAL_SAMPLES))
	);
	let error = result.unwrap_err();
	assert!(error.to_resolve_error().is_none(), "予備の入力へ回らない");
}

/// `remux_head` も、確保の前にサンプルの数の合計を確かめること。
#[test]
fn remux_head_rejects_total_sample_count_over_cap() {
	let per = SAMPLES_PER_BIG_FRAGMENT as usize;
	let fragment = FragmentInfo {
		payload_start: 0,
		payload_len: per as u64,
		sample_sizes: vec![1; per],
		sample_durations: vec![1024; per],
		parts: vec![PayloadPart {
			start: 0,
			len: per as u64,
		}],
	};
	let fragments = vec![fragment; MAX_TOTAL_SAMPLES / per + 1];
	assert_eq!(
		remux_head(&fixture_init(), &fragments),
		Err(HlsError::UnexpectedShape(TOO_MANY_TOTAL_SAMPLES))
	);
}

/// 暗号化の試験の鍵。
const TEST_KEY: [u8; 16] = *b"0123456789abcdef";
/// 暗号化の試験の IV (一覧の `IV=0x…` に書く値)。
const TEST_IV: [u8; 16] = [
	0x2C, 0x88, 0x01, 0x23, 0x45, 0x67, 0x89, 0xAB, 0xCD, 0xEF, 0x10, 0x32, 0x54, 0x76, 0x98, 0xBA,
];
/// 暗号化の試験の鍵のファイルの名前。
const KEY_FILE: &str = "key.bin";
/// 暗号化の試験の鍵の道。
const KEY_PATH: &str = "/key.bin";
/// 鍵と断片に付ける Cookie。
const TEST_COOKIE: &str = "domand_bid=b";
/// `mdat` の見出しを置く位置 (最初の取得の 4096 バイトより後)。
const LATE_MDAT_AT: usize = 5000;
/// AES の区切りの大きさ。
const BLOCK: u64 = 16;

/// `data` を AES-128-CBC (PKCS#7) で暗号化する。
fn encrypt(data: &[u8], key: [u8; 16], iv: [u8; 16]) -> Vec<u8> {
	use cbc::cipher::block_padding::Pkcs7;
	use cbc::cipher::{BlockModeEncrypt, KeyIvInit};
	cbc::Encryptor::<aes::Aes128>::new(&key.into(), &iv.into()).encrypt_padded_vec::<Pkcs7>(data)
}

/// 16 進の文字列にする。
fn hex(bytes: &[u8]) -> String {
	bytes.iter().map(|b| format!("{b:02X}")).collect()
}

/// 試験の断片 `name` の平文 (`overrides` にあればその中身)。
fn plain_file(name: &str, overrides: &[(&str, Vec<u8>)]) -> Vec<u8> {
	overrides
		.iter()
		.find(|(n, _)| *n == name)
		.map(|(_, data)| data.clone())
		.unwrap_or_else(|| fixture_file(name))
}

/// 試験の断片を暗号化して置いた場所を作る。
///
/// - 初期化の断片は暗号化しない。一覧は `EXT-X-MAP` の後に `EXT-X-KEY:METHOD=AES-128,URI="key.bin",IV=0x…` を置く
/// - `overrides` の断片は、その中身を暗号化して置く
fn encrypted_dir(overrides: &[(&str, Vec<u8>)]) -> tempfile::TempDir {
	let dir = tempfile::tempdir().unwrap();
	std::fs::copy(fixture_dir().join("init.mp4"), dir.path().join("init.mp4")).unwrap();
	std::fs::write(dir.path().join(KEY_FILE), TEST_KEY).unwrap();
	let original = String::from_utf8(fixture_file("playlist.m3u8")).unwrap();
	let mut playlist = String::new();
	for line in original.lines() {
		playlist.push_str(line);
		playlist.push('\n');
		if line.starts_with("#EXT-X-MAP:") {
			playlist.push_str(&format!(
				"#EXT-X-KEY:METHOD=AES-128,URI=\"{KEY_FILE}\",IV=0x{}\n",
				hex(&TEST_IV)
			));
		} else if !line.is_empty() && !line.starts_with('#') {
			let plain = plain_file(line, overrides);
			std::fs::write(dir.path().join(line), encrypt(&plain, TEST_KEY, TEST_IV)).unwrap();
		}
	}
	std::fs::write(dir.path().join("playlist.m3u8"), playlist).unwrap();
	dir
}

/// 平文の試験の配信を立て、`overrides` の断片を差し替える。
async fn plain_server(overrides: &[(&str, Vec<u8>)]) -> HlsServer {
	let server = HlsServer::start_fixture(&fixture_path(), None).await;
	for (name, data) in overrides {
		server.replace_file(&format!("/{name}"), data.clone());
	}
	server
}

/// 暗号化した試験の配信を立てる。鍵の道は Cookie が無ければ 403。
async fn encrypted_server(overrides: &[(&str, Vec<u8>)]) -> (HlsServer, tempfile::TempDir) {
	let dir = encrypted_dir(overrides);
	let server = HlsServer::start_fixture(&dir.path().to_string_lossy(), None).await;
	server.require_cookie(KEY_PATH, TEST_COOKIE);
	(server, dir)
}

/// 暗号化した配信の鍵を 1 回取り、目録を作る。
async fn encrypted_index(server: &HlsServer, header_bytes: u32) -> Result<HlsIndex, HlsError> {
	let playlist = server.playlist();
	let key_ref = playlist.key().expect("鍵の印がありません").clone();
	let key = fetch_key(
		&client(),
		key_ref.uri(),
		&server.policy(),
		Some(TEST_COOKIE),
		Duration::from_secs(5),
	)
	.await?;
	let cipher = SegmentCipher::new(key, key_ref.iv(), playlist.media_sequence());
	build_index(
		&client(),
		playlist,
		&config(header_bytes, 16),
		Some(cipher),
		Some(TEST_COOKIE),
	)
	.await
}

/// 目録の位置の情報 (URL と断片の全長を除く)。配信元が違う目録を比べるために使う。
fn layout(index: &HlsIndex) -> Vec<(u64, u64, u64, Duration)> {
	index
		.segments()
		.iter()
		.map(|s| {
			(
				s.payload_start(),
				s.payload_len(),
				s.virtual_offset(),
				s.duration(),
			)
		})
		.collect()
}

/// `mdat` の見出しが `LATE_MDAT_AT` バイト目から始まるよう、`moof` の前に `free` を置いた断片 0。
fn late_mdat_fragment() -> Vec<u8> {
	let original = fixture_file("seg000.m4s");
	let info = parse_fragment(&original, &fixture_init()).unwrap();
	let mdat_at = info.payload_start as usize - 8;
	let filler = LATE_MDAT_AT - mdat_at;
	let mut nodes = parse_nodes(&original);
	let mut free = (filler as u32).to_be_bytes().to_vec();
	free.extend_from_slice(b"free");
	free.resize(filler, 0);
	nodes.insert(top_position(&nodes, b"moof"), Node::Leaf(free));
	let edited = serialize(&nodes);
	let edited_info = parse_fragment(&edited, &fixture_init()).unwrap();
	assert_eq!(edited_info.payload_start as usize, LATE_MDAT_AT + 8);
	edited
}

#[tokio::test]
async fn encrypted_index_matches_plain() {
	let plain = plain_server(&[]).await;
	let plain_index = build_index(&client(), plain.playlist(), &config(4096, 16), None, None)
		.await
		.unwrap();
	let (server, _dir) = encrypted_server(&[]).await;
	let index = encrypted_index(&server, 4096).await.unwrap();
	assert_eq!(index.head(), plain_index.head());
	assert_eq!(layout(&index), layout(&plain_index));
	assert_eq!(index.total_len(), plain_index.total_len());
	assert!(index.cipher().is_some());
	assert!(plain_index.cipher().is_none());
	for (i, segment) in index.segments().iter().enumerate() {
		let cipher_len = server.file(server.segment_path(i)).len() as u64;
		assert_eq!(segment.file_len(), cipher_len);
		assert_eq!(cipher_len % BLOCK, 0);
		assert!(cipher_len > plain_index.segments()[i].file_len());
	}
}

#[tokio::test]
async fn encrypted_fragment_head_refetch() {
	let late = late_mdat_fragment();
	let overrides = [("seg000.m4s", late)];
	let plain = plain_server(&overrides).await;
	let plain_index = build_index(&client(), plain.playlist(), &config(4096, 16), None, None)
		.await
		.unwrap();
	let (server, _dir) = encrypted_server(&overrides).await;
	let index = encrypted_index(&server, 4096).await.unwrap();
	assert_eq!(index.head(), plain_index.head());
	assert_eq!(layout(&index), layout(&plain_index));
	let ranges: Vec<(u64, u64)> = server
		.requests()
		.into_iter()
		.filter(|r| r.path == "/seg000.m4s")
		.filter_map(|r| r.range)
		.collect();
	assert!(ranges.len() >= 2, "{ranges:?}");
	assert_eq!(ranges[0], (0, 4095));
	for (start, end) in &ranges {
		assert_eq!(start % BLOCK, 0, "{ranges:?}");
		assert_eq!((end + 1) % BLOCK, 0, "{ranges:?}");
	}
	assert!(
		ranges.windows(2).all(|w| w[0].1 + 1 == w[1].0),
		"{ranges:?}"
	);
}

#[tokio::test]
async fn header_bytes_rounded_up_to_block() {
	// 16 の倍数でない header_bytes も、最初の Range は 16 の倍数の区切りに切り上げる
	let (server, _dir) = encrypted_server(&[]).await;
	encrypted_index(&server, 4000).await.unwrap();
	let first = server
		.requests()
		.into_iter()
		.find(|r| r.path == "/seg000.m4s")
		.and_then(|r| r.range)
		.unwrap();
	assert_eq!(first, (0, 4000_u64.div_ceil(BLOCK) * BLOCK - 1));
}

#[tokio::test]
async fn key_requires_cookie() {
	let (server, _dir) = encrypted_server(&[]).await;
	let key_url = server.url(KEY_PATH);
	let timeout = Duration::from_secs(5);
	assert_eq!(
		fetch_key(&client(), &key_url, &server.policy(), None, timeout)
			.await
			.unwrap_err(),
		HlsError::Http(StatusCode::FORBIDDEN)
	);
	assert_eq!(
		fetch_key(
			&client(),
			&key_url,
			&server.policy(),
			Some(TEST_COOKIE),
			timeout
		)
		.await
		.unwrap(),
		TEST_KEY
	);
	// 許可の外の鍵の URL には要求を送らない
	let before = server.requests().len();
	let strict = HostPolicy::new(vec![TEST_HOST.to_owned()], true);
	assert_eq!(
		fetch_key(&client(), &key_url, &strict, Some(TEST_COOKIE), timeout)
			.await
			.unwrap_err(),
		HlsError::HostNotAllowed
	);
	assert_eq!(server.requests().len(), before);
}

#[tokio::test]
async fn key_wrong_size_rejected() {
	let (server, _dir) = encrypted_server(&[]).await;
	let key_url = server.url(KEY_PATH);
	for len in [15, 17, 0] {
		server.replace_file(KEY_PATH, vec![7; len]);
		assert!(
			matches!(
				fetch_key(
					&client(),
					&key_url,
					&server.policy(),
					Some(TEST_COOKIE),
					Duration::from_secs(5)
				)
				.await,
				Err(HlsError::UnexpectedShape(_))
			),
			"{len} バイト"
		);
	}
}

#[tokio::test]
async fn encrypted_index_range_ignored() {
	let overrides = [("seg000.m4s", late_mdat_fragment())];
	let (ranged, _dir_a) = encrypted_server(&overrides).await;
	let expected = encrypted_index(&ranged, 4096).await.unwrap();
	let (server, _dir_b) = encrypted_server(&overrides).await;
	server.ignore_segment_ranges();
	let index = encrypted_index(&server, 4096).await.unwrap();
	assert_eq!(index.head(), expected.head());
	assert_eq!(layout(&index), layout(&expected));
	for (i, segment) in index.segments().iter().enumerate() {
		assert_eq!(
			segment.file_len(),
			server.file(server.segment_path(i)).len() as u64
		);
		// 200 の本文の続きから読むため、見出しが遠い断片でも要求は 1 回
		assert_eq!(server.request_count(server.segment_path(i)), 1);
	}
}

/// Range を無視した配信元から読み切る暗号化の断片の大きさの上限 (本体の `MAX_ENCRYPTED_SEGMENT_BYTES` と同じ値)。
const MAX_ENCRYPTED_SEGMENT_BYTES: usize = 8 * 1024 * 1024;

#[tokio::test]
async fn encrypted_index_range_ignored_chunked() {
	// so の動画の配信元: Range を無視し、Content-Length を付けずに chunked で全体を返す
	let overrides = [("seg000.m4s", late_mdat_fragment())];
	let (ranged, _dir_a) = encrypted_server(&overrides).await;
	let expected = encrypted_index(&ranged, 4096).await.unwrap();
	let (server, _dir_b) = encrypted_server(&overrides).await;
	server.ignore_segment_ranges_chunked();
	let index = encrypted_index(&server, 4096).await.unwrap();
	assert_eq!(index.head(), expected.head());
	assert_eq!(layout(&index), layout(&expected));
	for (i, segment) in index.segments().iter().enumerate() {
		let cipher_len = server.file(server.segment_path(i)).len() as u64;
		assert_eq!(segment.file_len(), cipher_len);
		assert_eq!(segment.file_len(), expected.segments()[i].file_len());
		assert_eq!(server.request_count(server.segment_path(i)), 1);
	}
}

#[tokio::test]
async fn encrypted_range_ignored_body_over_cap() {
	// Range を無視して返す本文は上限まで読み切り、超えたら形の外れにする (Content-Length の有無によらない)
	for chunked in [false, true] {
		let (server, _dir) = encrypted_server(&[]).await;
		let path = server.segment_path(3).to_owned();
		server.replace_file(&path, vec![0x5A; MAX_ENCRYPTED_SEGMENT_BYTES + 16]);
		if chunked {
			server.ignore_segment_ranges_chunked();
		} else {
			server.ignore_segment_ranges();
		}
		assert_eq!(
			encrypted_index(&server, 4096).await.unwrap_err(),
			HlsError::UnexpectedShape("response body too large"),
			"chunked = {chunked}"
		);
	}
}

#[tokio::test]
async fn range_ignored_still_rejected_for_plain() {
	// 暗号化の無い (SoundCloud の) 目録は、今までどおり 206 だけを受ける
	let server = plain_server(&[]).await;
	server.ignore_segment_ranges();
	assert_eq!(
		build_index(&client(), server.playlist(), &config(4096, 16), None, None)
			.await
			.unwrap_err(),
		HlsError::UnexpectedShape("range not honored")
	);
}

#[tokio::test]
async fn key_fetched_once() {
	let (server, _dir) = encrypted_server(&[]).await;
	// 2 回目からは解けない別の値を返す鍵の道
	server.change_after_first(KEY_PATH, vec![0xEE; 16]);
	let plain = plain_server(&[]).await;
	let plain_index = build_index(&client(), plain.playlist(), &config(4096, 16), None, None)
		.await
		.unwrap();
	let index = encrypted_index(&server, 4096).await.unwrap();
	assert_eq!(server.request_count(KEY_PATH), 1);
	assert_eq!(layout(&index), layout(&plain_index));
	// 目録の持つ鍵で、断片の全体を解くと平文に戻る
	let cipher = index.cipher().expect("目録が鍵を持っていません");
	for (i, segment) in index.segments().iter().enumerate() {
		let body = client()
			.get(segment.url().clone())
			.header(reqwest::header::COOKIE, TEST_COOKIE)
			.send()
			.await
			.unwrap()
			.bytes()
			.await
			.unwrap();
		let name = server.segment_path(i).trim_start_matches('/').to_owned();
		assert_eq!(cipher.decrypt_whole(i, &body).unwrap(), fixture_file(&name));
	}
	assert_eq!(server.request_count(KEY_PATH), 1);
}

#[tokio::test]
async fn segments_send_cookie() {
	let (server, _dir) = encrypted_server(&[]).await;
	fetch_playlist(
		&client(),
		&server.playlist_url(),
		&server.policy(),
		2000,
		Duration::from_secs(5),
		Some(TEST_COOKIE),
		Encryption::AllowAes128,
	)
	.await
	.unwrap();
	encrypted_index(&server, 4096).await.unwrap();
	let requests = server.requests();
	assert!(requests.len() > server.segment_count() + 2);
	for request in &requests {
		assert_eq!(
			request.cookie.as_deref(),
			Some(TEST_COOKIE),
			"{}",
			request.path
		);
	}
	// 暗号化の無い SoundCloud の目録では付けない
	let plain = plain_server(&[]).await;
	build_index(&client(), plain.playlist(), &config(4096, 16), None, None)
		.await
		.unwrap();
	assert!(plain.requests().iter().all(|r| r.cookie.is_none()));
}

#[tokio::test]
async fn encrypted_playlist_rejected_without_allowance() {
	// SoundCloud の取り方 (Reject) では、同じ暗号化の一覧を今までどおり断る
	let (server, _dir) = encrypted_server(&[]).await;
	assert_eq!(
		fetch_playlist(
			&client(),
			&server.playlist_url(),
			&server.policy(),
			2000,
			Duration::from_secs(5),
			None,
			Encryption::Reject,
		)
		.await
		.unwrap_err(),
		HlsError::Encrypted
	);
}

#[test]
fn policy_expiry_read() {
	use base64::Engine;
	let policy_json = r#"{"Statement":[{"Resource":"https://asset.domand.nicovideo.jp/x/*","Condition":{"DateLessThan":{"AWS:EpochTime":1764700000}}}]}"#;
	let encoded = base64::engine::general_purpose::STANDARD
		.encode(policy_json)
		.replace('+', "-")
		.replace('=', "_")
		.replace('/', "~");
	let base = "https://asset.domand.nicovideo.jp/x/1.cmfa";
	let with_policy = Url::parse(&format!(
		"{base}?session=s&Policy={encoded}&Signature=sig&Key-Pair-Id=k"
	))
	.unwrap();
	assert_eq!(expires_of(&with_policy), Some(1_764_700_000));
	// expires= があればそれを使う (SoundCloud の今の値は変わらない)
	let with_both = Url::parse(&format!("{base}?expires=1900000000&Policy={encoded}")).unwrap();
	assert_eq!(expires_of(&with_both), Some(1_900_000_000));
	let soundcloud = Url::parse(&format!("{base}?expires=1900000000")).unwrap();
	assert_eq!(expires_of(&soundcloud), Some(1_900_000_000));
	// どちらも無い、または Policy が読めなければ None
	assert_eq!(expires_of(&Url::parse(base).unwrap()), None);
	let broken = Url::parse(&format!("{base}?Policy=not-base64!")).unwrap();
	assert_eq!(expires_of(&broken), None);
	// 標準の base64 が `+`・`/`・`=` を含む方針でも、CloudFront の置き換えを戻して読める
	// (`~~~` は `fn5+`、`???` は `Pz8/` になる。前置きの長さを変えて 3 バイトの区切りと `=` の埋め草を合わせる)
	let (json, standard) = (0..6)
		.map(|filler| {
			let json = format!(
				r#"{{"Statement":[{{"Resource":"https://asset.domand.nicovideo.jp/{}~~~~~~??????/*","Condition":{{"DateLessThan":{{"AWS:EpochTime":1764800000}}}}}}]}}"#,
				"x".repeat(filler)
			);
			let standard = base64::engine::general_purpose::STANDARD.encode(&json);
			(json, standard)
		})
		.find(|(_, standard)| ['+', '/', '='].iter().all(|c| standard.contains(*c)))
		.expect("`+`・`/`・`=` を含む base64 を作れません");
	assert!(json.contains("~~~"));
	let cloudfront = standard
		.replace('+', "-")
		.replace('=', "_")
		.replace('/', "~");
	assert!(!cloudfront.contains(['+', '/', '=']));
	let url = Url::parse(&format!("{base}?Policy={cloudfront}&Signature=sig")).unwrap();
	assert_eq!(expires_of(&url), Some(1_764_800_000));
}

#[tokio::test]
async fn cipher_mismatch_rejected() {
	// 一覧の鍵の有無と復号の器の有無が合わなければ、要求を送らずに断る
	let mismatch = HlsError::UnexpectedShape("playlist encryption and cipher disagree");
	let (server, _dir) = encrypted_server(&[]).await;
	assert_eq!(
		build_index(
			&client(),
			server.playlist(),
			&config(4096, 16),
			None,
			Some(TEST_COOKIE)
		)
		.await
		.unwrap_err(),
		mismatch
	);
	assert!(server.requests().is_empty());
	let plain = plain_server(&[]).await;
	let cipher = SegmentCipher::new(TEST_KEY, KeyIv::Explicit(TEST_IV), 0);
	assert_eq!(
		build_index(
			&client(),
			plain.playlist(),
			&config(4096, 16),
			Some(cipher),
			None
		)
		.await
		.unwrap_err(),
		mismatch
	);
	assert!(plain.requests().is_empty());
}
