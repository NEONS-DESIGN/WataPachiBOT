//! HLS の断片の AES-128-CBC の復号と、鍵の取得。
//!
//! - 断片は丸ごと AES-128-CBC で暗号化され、末尾に PKCS#7 の埋め草がある (RFC 8216 の `METHOD=AES-128`)
//! - 断片の先頭だけを解くとき (目録の組み立て) は埋め草を外さない。全体を解くとき (再生) は外す
//! - 鍵・鍵の URL・Cookie は `Debug` にもエラーの文言にも出さない

use std::fmt;
use std::time::Duration;

use cbc::cipher::block_padding::{NoPadding, Pkcs7};
use cbc::cipher::{BlockModeDecrypt, KeyIvInit};
use reqwest::StatusCode;
use url::Url;

use super::playlist::{read_body_limited, HostPolicy, KeyIv};
use super::{cookie_header, with_cookie, HlsError};

/// AES の区切り (ブロック) の大きさ (バイト)。IV の大きさも同じ。
pub const AES_BLOCK_BYTES: usize = 16;
/// AES-128 の鍵の大きさ (バイト)。
pub const AES_KEY_BYTES: usize = 16;

/// 断片 1 つ分の復号の器。鍵と IV の決め方を持つ。
///
/// - 作るのは鍵を 1 回だけ取った呼び出し側 (`fetch_key` の後)。目録に持たせて再生でも使う
/// - `Debug` は鍵と IV を伏せる
#[derive(Clone, PartialEq, Eq)]
pub struct SegmentCipher {
	/// 鍵 (ログに出さない)
	key: [u8; AES_KEY_BYTES],
	/// IV の決め方
	iv: KeyIv,
	/// `EXT-X-MEDIA-SEQUENCE` の値 (IV を断片の番号から決めるときの起点)
	media_sequence: u64,
}

impl fmt::Debug for SegmentCipher {
	/// 鍵を伏せて書く。
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("SegmentCipher")
			.field("key", &"…")
			.field("iv", &self.iv)
			.field("media_sequence", &self.media_sequence)
			.finish()
	}
}

impl SegmentCipher {
	/// 鍵と IV の決め方から作る。
	///
	/// # 引数
	/// - `key`: `fetch_key` で取った鍵
	/// - `iv`: 一覧の `IV` (`HlsKeyRef::iv`)
	/// - `media_sequence`: 一覧の `EXT-X-MEDIA-SEQUENCE` (`HlsPlaylist::media_sequence`)
	///
	/// # 戻り値
	/// 復号の器
	///
	/// # 呼び出し例
	/// `let cipher = SegmentCipher::new(key, key_ref.iv(), playlist.media_sequence());`
	pub fn new(key: [u8; AES_KEY_BYTES], iv: KeyIv, media_sequence: u64) -> Self {
		Self {
			key,
			iv,
			media_sequence,
		}
	}

	/// 断片 `segment` (一覧の 0 始まりの順) の IV を求める。
	///
	/// - `Explicit` は一覧の値をそのまま使う
	/// - `Sequence` は `media_sequence + segment` を 128 ビットのビッグエンディアンにする
	///
	/// # 引数
	/// - `segment`: 一覧の中の断片の順 (0 始まり)
	///
	/// # 戻り値
	/// 16 バイトの IV
	///
	/// # エラー
	/// 断片の番号が `u64` を超えるとき `UnexpectedShape`。
	///
	/// # 呼び出し例
	/// `let iv = cipher.iv_for(3)?;`
	pub fn iv_for(&self, segment: usize) -> Result<[u8; AES_BLOCK_BYTES], HlsError> {
		match self.iv {
			KeyIv::Explicit(iv) => Ok(iv),
			KeyIv::Sequence => {
				let number = u64::try_from(segment)
					.ok()
					.and_then(|segment| self.media_sequence.checked_add(segment))
					.ok_or(HlsError::UnexpectedShape("media sequence overflow"))?;
				Ok(u128::from(number).to_be_bytes())
			}
		}
	}

	/// 断片の先頭 (暗号文の先頭から 16 の倍数のバイト) を解く。埋め草は外さない。
	///
	/// - CBC は区切りごとに前の暗号文だけで解けるため、先頭の一部だけでも平文の先頭が得られる
	///
	/// # 引数
	/// - `segment`: 一覧の中の断片の順 (0 始まり)
	/// - `data`: 暗号文の先頭。大きさは 16 の倍数
	///
	/// # 戻り値
	/// `data` と同じ大きさの平文
	///
	/// # エラー
	/// `data` の大きさが 16 の倍数でない、IV が求められないとき `UnexpectedShape`。
	///
	/// # 呼び出し例
	/// `let plain = cipher.decrypt_prefix(0, &head[..4096])?;`
	pub fn decrypt_prefix(&self, segment: usize, data: &[u8]) -> Result<Vec<u8>, HlsError> {
		if !data.len().is_multiple_of(AES_BLOCK_BYTES) {
			return Err(HlsError::UnexpectedShape("ciphertext not block aligned"));
		}
		if data.is_empty() {
			return Ok(Vec::new());
		}
		let iv = self.iv_for(segment)?;
		cbc::Decryptor::<aes::Aes128>::new(&self.key.into(), &iv.into())
			.decrypt_padded_vec::<NoPadding>(data)
			.map_err(|_| HlsError::UnexpectedShape("ciphertext not block aligned"))
	}

	/// 断片の全体を解き、PKCS#7 の埋め草を外す。
	///
	/// # 引数
	/// - `segment`: 一覧の中の断片の順 (0 始まり)
	/// - `data`: 断片の暗号文の全体
	///
	/// # 戻り値
	/// 埋め草を外した平文
	///
	/// # エラー
	/// 大きさが 0 か 16 の倍数でない、埋め草が不正 (鍵や IV が違うときを含む)、IV が求められないとき `UnexpectedShape`。
	///
	/// # 呼び出し例
	/// `let plain = cipher.decrypt_whole(segment, &body)?;`
	pub fn decrypt_whole(&self, segment: usize, data: &[u8]) -> Result<Vec<u8>, HlsError> {
		if data.is_empty() || !data.len().is_multiple_of(AES_BLOCK_BYTES) {
			return Err(HlsError::UnexpectedShape("ciphertext not block aligned"));
		}
		let iv = self.iv_for(segment)?;
		cbc::Decryptor::<aes::Aes128>::new(&self.key.into(), &iv.into())
			.decrypt_padded_vec::<Pkcs7>(data)
			.map_err(|_| HlsError::UnexpectedShape("invalid padding"))
	}
}

/// 鍵の URL から鍵の 16 バイトを取る。転送はたどらない。
///
/// - 要求の前に `url` を `policy` で確かめる
/// - `cookie` があれば `Cookie` の見出しに付ける (ニコニコ動画の `domand_bid`)
/// - 送信から本文の読み終わりまでを `timeout` で包む
/// - `so` の鍵の URL は 1 回しか使えないため、呼び出し側は解決 1 回につき 1 回だけ呼ぶ
///
/// # 引数
/// - `client`: HTTP のクライアント (転送をたどらない設定)
/// - `url`: 鍵の URL (`HlsKeyRef::uri`。ログに出さない)
/// - `policy`: URL の判定
/// - `cookie`: `Cookie` の見出しの値 (ログに出さない)
/// - `timeout`: 通信全体の上限時間
///
/// # 戻り値
/// 鍵
///
/// # エラー
/// - `HostNotAllowed`: `url` が許可の外、または転送された
/// - `Http`: 200 以外の状態コード (3xx を含む)
/// - `Transport`: 送受信の失敗
/// - `Timeout`: `timeout` を過ぎた
/// - `UnexpectedShape`: 本文が 16 バイトちょうどでない、`cookie` が見出しの値として使えない
///
/// # 呼び出し例
/// ```ignore
/// let key = fetch_key(&client, key_ref.uri(), &policy, cookie, Duration::from_secs(15)).await?;
/// ```
pub async fn fetch_key(
	client: &reqwest::Client,
	url: &Url,
	policy: &HostPolicy,
	cookie: Option<&str>,
	timeout: Duration,
) -> Result<[u8; AES_KEY_BYTES], HlsError> {
	if !policy.allows(url) {
		return Err(HlsError::HostNotAllowed);
	}
	let cookie = cookie_header(cookie)?;
	let fetch = async {
		let response = with_cookie(client.get(url.clone()), cookie.as_ref())
			.send()
			.await
			.map_err(HlsError::transport)?;
		if response.url() != url {
			return Err(HlsError::HostNotAllowed);
		}
		if response.status() != StatusCode::OK {
			return Err(HlsError::Http(response.status()));
		}
		read_body_limited(response, AES_KEY_BYTES).await
	};
	let body = tokio::time::timeout(timeout, fetch)
		.await
		.map_err(|_| HlsError::Timeout)??;
	<[u8; AES_KEY_BYTES]>::try_from(body.as_slice())
		.map_err(|_| HlsError::UnexpectedShape("key length is not 16 bytes"))
}

#[cfg(test)]
mod tests {
	use cbc::cipher::BlockModeEncrypt;

	use super::*;
	use crate::audio::hls::playlist::{parse_playlist, Encryption};

	/// 試験の鍵。
	const KEY: [u8; AES_KEY_BYTES] = [
		0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE,
		0xFF,
	];
	/// 試験の IV。
	const IV: [u8; AES_BLOCK_BYTES] = [0x2C; AES_BLOCK_BYTES];
	/// 3 区切りより短い平文 (埋め草を足すと 3 区切り)。
	const PLAIN: &[u8] = b"styp moof mdat: forty-four bytes of payload.";

	/// 平文を AES-128-CBC (PKCS#7) で暗号化する。
	fn encrypt(plain: &[u8], iv: [u8; AES_BLOCK_BYTES]) -> Vec<u8> {
		cbc::Encryptor::<aes::Aes128>::new(&KEY.into(), &iv.into())
			.encrypt_padded_vec::<Pkcs7>(plain)
	}

	#[test]
	fn decrypt_matches_reference() {
		let cipher_text = encrypt(PLAIN, IV);
		assert_eq!(cipher_text.len(), 3 * AES_BLOCK_BYTES);
		let cipher = SegmentCipher::new(KEY, KeyIv::Explicit(IV), 0);
		assert_eq!(cipher.decrypt_whole(5, &cipher_text).unwrap(), PLAIN);
	}

	#[test]
	fn decrypt_prefix_matches_whole() {
		let cipher_text = encrypt(PLAIN, IV);
		let cipher = SegmentCipher::new(KEY, KeyIv::Explicit(IV), 0);
		let prefix = cipher.decrypt_prefix(0, &cipher_text[..32]).unwrap();
		let whole = cipher.decrypt_whole(0, &cipher_text).unwrap();
		assert_eq!(prefix, &whole[..32]);
		assert!(cipher.decrypt_prefix(0, &[]).unwrap().is_empty());
		assert!(matches!(
			cipher.decrypt_prefix(0, &cipher_text[..20]),
			Err(HlsError::UnexpectedShape(_))
		));
	}

	#[test]
	fn sequence_iv() {
		let cipher = SegmentCipher::new(KEY, KeyIv::Sequence, 1);
		let mut one = [0u8; AES_BLOCK_BYTES];
		one[AES_BLOCK_BYTES - 1] = 1;
		assert_eq!(cipher.iv_for(0).unwrap(), one);
		let mut three = [0u8; AES_BLOCK_BYTES];
		three[AES_BLOCK_BYTES - 1] = 3;
		assert_eq!(cipher.iv_for(2).unwrap(), three);
		// 断片の番号を IV にして暗号化したものを戻せる
		let cipher_text = encrypt(PLAIN, three);
		assert_eq!(cipher.decrypt_whole(2, &cipher_text).unwrap(), PLAIN);
		let overflow = SegmentCipher::new(KEY, KeyIv::Sequence, u64::MAX);
		assert!(matches!(
			overflow.iv_for(1),
			Err(HlsError::UnexpectedShape(_))
		));
	}

	#[test]
	fn bad_padding_rejected() {
		let mut cipher_text = encrypt(PLAIN, IV);
		// 最後の区切りの前の区切りを変えると、最後の区切りの平文 (埋め草) が崩れる
		let at = cipher_text.len() - AES_BLOCK_BYTES - 1;
		cipher_text[at] ^= 0x55;
		let cipher = SegmentCipher::new(KEY, KeyIv::Explicit(IV), 0);
		assert_eq!(
			cipher.decrypt_whole(0, &cipher_text),
			Err(HlsError::UnexpectedShape("invalid padding"))
		);
		assert!(matches!(
			cipher.decrypt_whole(0, &[]),
			Err(HlsError::UnexpectedShape(_))
		));
		assert!(matches!(
			cipher.decrypt_whole(0, &[0; 17]),
			Err(HlsError::UnexpectedShape(_))
		));
	}

	#[test]
	fn key_debug_redacted() {
		let cipher = SegmentCipher::new(KEY, KeyIv::Explicit(IV), 0);
		let text = format!("{cipher:?}").to_ascii_lowercase();
		for needle in [
			"00112233", "ffeeddcc", "aabbccdd", "2c2c2c2c", "[0, 17", "44, 44",
		] {
			assert!(!text.contains(needle), "{text}");
		}
		assert!(text.contains("segmentcipher"));
	}

	#[test]
	fn playlist_debug_redacts_key_url() {
		let key_url =
			"https://delivery.domand.nicovideo.jp/hlsbid/secret-path/keys/audio.key?session=s";
		let text = format!(
			"#EXTM3U\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXT-X-MAP:URI=\"https://asset.domand.nicovideo.jp/x/init.cmfa\"\n\
			 #EXT-X-KEY:METHOD=AES-128,URI=\"{key_url}\",IV=0x2C2C2C2C2C2C2C2C2C2C2C2C2C2C2C2C\n\
			 #EXTINF:6.0,\nhttps://asset.domand.nicovideo.jp/x/1.cmfa?Policy=p\n#EXT-X-ENDLIST\n"
		);
		let base = Url::parse("https://delivery.domand.nicovideo.jp/x/a.m3u8").unwrap();
		let policy = HostPolicy::new(
			vec![
				"delivery.domand.nicovideo.jp".into(),
				"asset.domand.nicovideo.jp".into(),
			],
			true,
		);
		let playlist = parse_playlist(&text, &base, &policy, 10, Encryption::AllowAes128).unwrap();
		let debug = format!("{playlist:?}");
		for needle in ["secret-path", "audio.key", "session=", "2C2C", "44, 44"] {
			assert!(!debug.contains(needle), "{debug}");
		}
		assert!(debug.contains("HlsKeyRef"), "{debug}");
	}
}
