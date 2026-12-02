//! 多数の入力で性質を確かめる試験 (解析器、AES、HLS の属性、URL の分類)。

use aes::cipher::{BlockModeEncrypt, KeyIvInit};
use cbc::cipher::block_padding::Pkcs7;
use proptest::collection::vec;
use proptest::prelude::*;
use url::Url;
use watapachi_bot::audio::hls::{
	parse_playlist, Encryption, HostPolicy, KeyIv, SegmentCipher, AES_BLOCK_BYTES, AES_KEY_BYTES,
};
use watapachi_bot::commands::parse;
use watapachi_bot::config::LimitsConfig;
use watapachi_bot::gateway::route::AttachmentSummary;
use watapachi_bot::guild::query::{classify, Query};

/// 1 つの性質あたりの件数。
const CASES: u32 = 256;
/// コマンドの接頭辞。
const PREFIX: &str = "?";
/// 平文の最大の長さ (バイト)。
const MAX_PLAIN_BYTES: usize = 4096;
/// 初期化の断片の許可するホスト。
const ASSET_HOST: &str = "asset.example.test";
/// 一覧の URL。
const PLAYLIST_URL: &str = "https://asset.example.test/p/audio.m3u8";
/// 一覧に許す断片の最大数。
const MAX_SEGMENTS: u32 = 100;
/// 既知のコマンド名 (別名を含む)。
const COMMAND_NAMES: &[&str] = &[
	"help", "p", "play", "pause", "ps", "resume", "rs", "replay", "rp", "skip", "s", "qlist", "ql",
	"pnow", "pn", "clear", "loop", "sh", "shuffle", "vol", "volume", "history", "move", "rejoin",
	"rj", "leave", "setting",
];

/// 数値引数の上限。
///
/// # 戻り値
/// 試験用の上限の設定
fn limits() -> LimitsConfig {
	LimitsConfig {
		queue_limit_max: 10000,
		playlist_limit_max: 500,
		alone_timeout_max_secs: 600,
		actor_mailbox: 64,
		actor_idle_timeout_secs: 60,
	}
}

/// 文字ごとに大文字か小文字かを `flags` で決めて並べ直す。
///
/// # 引数
/// - `text`: ASCII の文字列
/// - `flags`: 真なら大文字にする。足りない分は小文字
///
/// # 戻り値
/// 大文字小文字を変えた文字列
fn recase(text: &str, flags: &[bool]) -> String {
	text.chars()
		.enumerate()
		.map(|(i, c)| {
			if flags.get(i).copied().unwrap_or(false) {
				c.to_ascii_uppercase()
			} else {
				c.to_ascii_lowercase()
			}
		})
		.collect()
}

proptest! {
	#![proptest_config(ProptestConfig::with_cases(CASES))]

	/// 任意の文字列でパニックしない。
	#[test]
	fn parser_never_panics(content in any::<String>(), prefix in any::<String>()) {
		let _ = parse(&prefix, &content, &limits(), &AttachmentSummary::default());
		let _ = parse(PREFIX, &format!("{PREFIX}{content}"), &limits(), &AttachmentSummary::default());
	}

	/// 実在のコマンド名の後ろに任意の引数 (制御文字、巨大な数、全角を含む) が続いてもパニックしない。
	#[test]
	fn parser_never_panics_on_known_command_args(
		index in 0..COMMAND_NAMES.len(),
		args in any::<String>(),
		separator in prop::sample::select(vec![" ", "\u{3000}", "\t", "\n"]),
		digits in "[0-9\u{ff10}-\u{ff19}+ -]{0,40}",
	) {
		let name = COMMAND_NAMES[index];
		for tail in [&args, &digits] {
			let _ = parse(PREFIX, &format!("{PREFIX}{name}{separator}{tail}"), &limits(), &AttachmentSummary::default());
			let _ = parse(PREFIX, &format!("{PREFIX}setting {name} {tail}"), &limits(), &AttachmentSummary::default());
		}
	}

	/// 既知のコマンド名の大文字小文字を変えても結果が同じ。
	#[test]
	fn parser_ignores_command_case(
		index in 0..COMMAND_NAMES.len(),
		flags in vec(any::<bool>(), 0..16),
		args in "[ -~]{0,24}",
	) {
		let name = COMMAND_NAMES[index];
		let lower = parse(PREFIX, &format!("{PREFIX}{name} {args}"), &limits(), &AttachmentSummary::default());
		let mixed = parse(
			PREFIX,
			&format!("{PREFIX}{} {args}", recase(name, &flags)),
			&limits(),
			&AttachmentSummary::default(),
		);
		prop_assert!(lower.is_some());
		prop_assert_eq!(lower, mixed);
	}

	/// 任意の鍵・IV・平文で、暗号化したものを戻せる。先頭の一部の復号は全体の先頭と一致する。
	#[test]
	fn aes_round_trip(
		key in any::<[u8; AES_KEY_BYTES]>(),
		iv in any::<[u8; AES_BLOCK_BYTES]>(),
		plain in vec(any::<u8>(), 0..=MAX_PLAIN_BYTES),
		blocks in 0usize..=64,
	) {
		let cipher_text = cbc::Encryptor::<aes::Aes128>::new(&key.into(), &iv.into())
			.encrypt_padded_vec::<Pkcs7>(&plain);
		let cipher = SegmentCipher::new(key, KeyIv::Explicit(iv), 0);
		prop_assert_eq!(&cipher.decrypt_whole(0, &cipher_text).unwrap(), &plain);

		let whole_blocks = cipher_text.len() / AES_BLOCK_BYTES;
		let head = blocks.min(whole_blocks) * AES_BLOCK_BYTES;
		let prefix = cipher.decrypt_prefix(0, &cipher_text[..head]).unwrap();
		// 埋め草を外す前の全体の復号
		let whole = cipher.decrypt_prefix(0, &cipher_text).unwrap();
		prop_assert_eq!(&prefix[..], &whole[..head]);
		// 平文そのものとの突き合わせ (後ろの埋め草の分は平文に無いので、平文の長さまで)
		let known = head.min(plain.len());
		prop_assert_eq!(&prefix[..known], &plain[..known]);
	}

	/// IV を一覧の番号から決めるとき、`media_sequence + segment` を 128 ビットのビッグエンディアンにした IV で暗号化したものを戻せる。
	#[test]
	fn aes_sequence_iv_round_trip(
		key in any::<[u8; AES_KEY_BYTES]>(),
		media_sequence in 0..=u64::MAX / 2,
		segment in 0..=u32::MAX,
		plain in vec(any::<u8>(), 0..=MAX_PLAIN_BYTES),
	) {
		let number = u128::from(media_sequence) + u128::from(segment);
		let iv = number.to_be_bytes();
		let cipher_text = cbc::Encryptor::<aes::Aes128>::new(&key.into(), &iv.into())
			.encrypt_padded_vec::<Pkcs7>(&plain);
		let cipher = SegmentCipher::new(key, KeyIv::Sequence, media_sequence);
		let segment = usize::try_from(segment).unwrap();
		prop_assert_eq!(cipher.decrypt_whole(segment, &cipher_text).unwrap(), plain);
	}

	/// 番号が `u64` を超える断片は、IV を求められず失敗する。
	#[test]
	fn aes_sequence_iv_overflow_fails(
		key in any::<[u8; AES_KEY_BYTES]>(),
		headroom in 0u32..=1000,
		excess in 1u32..=1000,
	) {
		let media_sequence = u64::MAX - u64::from(headroom);
		let segment = usize::try_from(u64::from(headroom) + u64::from(excess)).unwrap();
		let cipher = SegmentCipher::new(key, KeyIv::Sequence, media_sequence);
		prop_assert!(cipher.iv_for(segment).is_err());
		prop_assert!(cipher.decrypt_whole(segment, &[0u8; AES_BLOCK_BYTES]).is_err());
	}

	/// 属性の一覧のどこに `URI` を置いても、`EXT-X-MAP` の URI の値が保たれる。
	#[test]
	fn playlist_attribute_round_trip(
		before in vec(("X-[A-Za-z0-9]{1,8}", "[^\"\r\n]{0,16}"), 0..4),
		after in vec(("X-[A-Za-z0-9]{1,8}", "[^\"\r\n]{0,16}"), 0..4),
		path in "[a-z0-9]{1,16}",
	) {
		let uri = format!("https://{ASSET_HOST}/x/{path}.cmfa");
		let mut attrs: Vec<String> = before.iter().map(|(k, v)| format!("{k}=\"{v}\"")).collect();
		attrs.push(format!("URI=\"{uri}\""));
		attrs.extend(after.iter().map(|(k, v)| format!("{k}=\"{v}\"")));
		let text = format!(
			"#EXTM3U\n#EXT-X-VERSION:6\n#EXT-X-TARGETDURATION:6\n#EXT-X-PLAYLIST-TYPE:VOD\n\
			 #EXT-X-MAP:{}\n#EXTINF:6.000,\nhttps://{ASSET_HOST}/x/1.cmfa\n#EXT-X-ENDLIST\n",
			attrs.join(",")
		);
		let base = Url::parse(PLAYLIST_URL).unwrap();
		let policy = HostPolicy::new(vec![ASSET_HOST.to_owned()], true);
		let playlist = parse_playlist(&text, &base, &policy, MAX_SEGMENTS, Encryption::Reject).unwrap();
		prop_assert_eq!(playlist.init_url().as_str(), uri.as_str());
	}
}

/// ホストの文字ごとの大文字小文字を `flags` で変え、`www_prefix` で `www.` を足す。
///
/// # 引数
/// - `template`: `{host}` を含む URL の型
/// - `host`: 小文字のホスト
/// - `flags`: 大文字にする文字
/// - `www_prefix`: 先頭に `www.` を足すか
///
/// # 戻り値
/// 組み直した URL
fn url_with_host(template: &str, host: &str, flags: &[bool], www_prefix: bool) -> String {
	let host = recase(host, flags);
	let host = if www_prefix {
		format!("www.{host}")
	} else {
		host
	};
	template.replace("{host}", &host)
}

proptest! {
	#![proptest_config(ProptestConfig::with_cases(CASES))]

	/// ホストの大文字小文字と `www.` の有無で、分類の結果が変わらない。
	#[test]
	fn classify_is_case_insensitive_on_host(
		case in prop::sample::select(vec![
			("https://{host}/watch?v=dQw4w9WgXcQ", "youtube.com", true),
			("https://{host}/playlist?list=PLabcdefghij", "youtube.com", true),
			("https://{host}/artist-name/track-name", "soundcloud.com", true),
			("https://{host}/artist-name/sets/set-name", "soundcloud.com", true),
			("https://{host}/watch/sm9", "nicovideo.jp", true),
			("https://{host}/track/some-track", "artist.bandcamp.com", false),
			("https://{host}/album/some-album", "artist.bandcamp.com", false),
		]),
		flags in vec(any::<bool>(), 0..24),
		www_prefix in any::<bool>(),
	) {
		let (template, host, allows_www) = case;
		let base = classify(&template.replace("{host}", &format!("www.{host}")));
		let canonical = classify(&template.replace("{host}", host));
		let varied = classify(&url_with_host(template, host, &flags, www_prefix && allows_www));
		prop_assert_ne!(&canonical, &Query::Unsupported);
		prop_assert_eq!(&varied, &canonical);
		if allows_www {
			prop_assert_eq!(&base, &canonical);
		}
	}
}
