//! 管理画面の証明書の作成と読み込み。
//! - 認証局とサーバーの証明書を一緒に作り、認証局の秘密鍵はどこにも残さない。
//!   利用者の PC に認証局を信頼させても、この鍵で別のサイトの証明書を作れない
//! - 認証局の証明書にも、使える IP アドレスと名前の制約を入れる
//! - 証明書の宛先は `server.json` に控え、設定と食い違うときは使わない
//!
//! 呼び出し方:
//! ```ignore
//! let issued = issue(ip, None, OffsetDateTime::now_utc())?;
//! issued.write(Path::new("data/web"))?;
//! let loaded = load(Path::new("data/web"), &address)?;
//! ```

use std::fs;
use std::io;
use std::net::Ipv4Addr;
use std::path::Path;
use std::sync::Arc;

use rcgen::{
	BasicConstraints, CertificateParams, CidrSubnet, DistinguishedName, DnType,
	ExtendedKeyUsagePurpose, GeneralSubtree, IsCa, Issuer, KeyPair, KeyUsagePurpose,
	NameConstraints, PKCS_ECDSA_P256_SHA256,
};
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::ServerConfig;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use time::{Duration, OffsetDateTime};

use crate::app::config_guard::replace_file;
use crate::config::WebAddress;

/// 認証局の証明書 (利用者の PC に信頼させるもの)。
pub const CA_FILE: &str = "ca.crt";
/// サーバーの証明書。
pub const CERT_FILE: &str = "server.crt";
/// サーバーの秘密鍵。
pub const KEY_FILE: &str = "server.key";
/// 証明書の宛先の控え。
pub const INFO_FILE: &str = "server.json";
/// 有効な日数 (5 年)。
const VALID_DAYS: i64 = 5 * 365;
/// 時計のずれに備えて、有効の始まりを早める日数。
const CLOCK_SKEW_DAYS: i64 = 1;
/// ホスト名を使わないときに、認証局に許す名前。実在しないと決められている名前にして、どの名前も使えなくする
const NO_HOSTNAME: &str = "invalid";
/// 認証局の名前。信頼された証明機関の一覧に出る
const CA_NAME: &str = "WataPachiBOT Web";
/// 1 つの IPv4 アドレスを表す長さ。
const SINGLE_ADDRESS: u8 = 32;

/// 証明書を使えない理由。
#[derive(Debug, thiserror::Error)]
pub enum CertError {
	/// ファイルが無い、読めない、書けない
	#[error("証明書のファイルを扱えません: {0}")]
	Io(#[from] io::Error),
	/// 証明書を作れない
	#[error("証明書を作れません: {0}")]
	Create(#[from] rcgen::Error),
	/// 中身が壊れている、鍵と合わない
	#[error("証明書の中身が不正です: {0}")]
	Invalid(String),
	/// 設定のアドレスか名前と違う
	#[error("証明書の宛先が [web] の設定と違います (証明書: {issued})。watapachi-bot web-setup を実行してください")]
	OtherAddress {
		/// 証明書の宛先
		issued: String,
	},
	/// 期限切れ
	#[error("証明書の期限が切れています。watapachi-bot web-setup を実行してください")]
	Expired,
}

/// 証明書の宛先の控え。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CertInfo {
	pub ip: Ipv4Addr,
	pub hostname: Option<String>,
	/// 期限の UNIX 秒
	pub not_after: i64,
	/// 認証局の証明書の指紋 (SHA-256)
	pub fingerprint: String,
}

/// 作った証明書。認証局の秘密鍵は持たない。
#[derive(Clone)]
pub struct IssuedCert {
	pub ca_pem: String,
	pub cert_pem: String,
	/// サーバーの秘密鍵 (PKCS#8)
	pub key_pem: String,
	pub info: CertInfo,
}

impl IssuedCert {
	/// ディレクトリに書く。
	///
	/// - 秘密鍵を書く前に、読める人をディレクトリの側で絞っておくこと
	///
	/// # 引数
	/// - `dir`: 書き先
	///
	/// # エラー
	/// 書けない
	///
	/// # 例
	/// `issued.write(Path::new("data/web"))?;`
	pub fn write(&self, dir: &Path) -> io::Result<()> {
		let info = serde_json::to_vec_pretty(&self.info).map_err(io::Error::other)?;
		replace_file(&dir.join(CA_FILE), self.ca_pem.as_bytes())?;
		replace_file(&dir.join(CERT_FILE), self.cert_pem.as_bytes())?;
		replace_file(&dir.join(KEY_FILE), self.key_pem.as_bytes())?;
		replace_file(&dir.join(INFO_FILE), &info)
	}
}

/// 認証局とサーバーの証明書を作る。
///
/// # 引数
/// - `ip`: 待ち受けのアドレス
/// - `hostname`: IP アドレスのほかに使う名前
/// - `now`: 今の時刻
///
/// # 戻り値
/// 作った証明書とサーバーの鍵。認証局の秘密鍵はこの関数の中で捨てる
///
/// # エラー
/// 名前が証明書に使えない、鍵を作れない
///
/// # 例
/// `let issued = issue("192.168.0.10".parse()?, None, OffsetDateTime::now_utc())?;`
pub fn issue(
	ip: Ipv4Addr,
	hostname: Option<&str>,
	now: OffsetDateTime,
) -> Result<IssuedCert, CertError> {
	let not_before = now - Duration::days(CLOCK_SKEW_DAYS);
	let not_after = now + Duration::days(VALID_DAYS);

	let mut ca = CertificateParams::default();
	ca.not_before = not_before;
	ca.not_after = not_after;
	ca.distinguished_name = named(DnType::CommonName, &format!("{CA_NAME} ({ip})"));
	ca.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
	ca.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
	ca.name_constraints = Some(NameConstraints {
		permitted_subtrees: vec![
			GeneralSubtree::IpAddress(CidrSubnet::from_v4_prefix(ip.octets(), SINGLE_ADDRESS)),
			GeneralSubtree::DnsName(hostname.unwrap_or(NO_HOSTNAME).to_owned()),
		],
		excluded_subtrees: Vec::new(),
	});
	let ca_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
	let ca_cert = ca.self_signed(&ca_key)?;

	let mut names = vec![ip.to_string()];
	names.extend(hostname.map(str::to_owned));
	let mut server = CertificateParams::new(names)?;
	server.not_before = not_before;
	server.not_after = not_after;
	// Windows の検証は CN もホスト名とみなして名前の制約と照らすため、表示の名前は CN に入れない
	server.distinguished_name = named(DnType::OrganizationName, CA_NAME);
	server.is_ca = IsCa::ExplicitNoCa;
	server.key_usages = vec![KeyUsagePurpose::DigitalSignature];
	server.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
	server.use_authority_key_identifier_extension = true;
	let server_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
	let server_cert = server.signed_by(&server_key, &Issuer::new(ca, ca_key))?;

	Ok(IssuedCert {
		info: CertInfo {
			ip,
			hostname: hostname.map(str::to_owned),
			not_after: not_after.unix_timestamp(),
			fingerprint: fingerprint(ca_cert.der()),
		},
		ca_pem: ca_cert.pem(),
		cert_pem: server_cert.pem(),
		key_pem: server_key.serialize_pem(),
	})
}

/// 1 つの項目だけの識別名を作る。
fn named(kind: DnType, name: &str) -> DistinguishedName {
	let mut found = DistinguishedName::new();
	found.push(kind, name);
	found
}

/// 証明書の指紋 (SHA-256) を `AB:CD:...` の形にする。
fn fingerprint(der: &[u8]) -> String {
	let bytes: Vec<String> = Sha256::digest(der)
		.iter()
		.map(|byte| format!("{byte:02X}"))
		.collect();
	bytes.join(":")
}

/// 証明書を読み、設定に合うか確かめて TLS の設定を作る。
///
/// - TLS 1.3 だけを受ける
///
/// # 引数
/// - `dir`: 証明書のディレクトリ
/// - `address`: `[web]` の設定
/// - `now`: 今の時刻
///
/// # 戻り値
/// TLS の設定と、証明書の宛先の控え
///
/// # エラー
/// ファイルが無い、壊れている、宛先が設定と違う、期限切れ
///
/// # 例
/// `let (tls, info) = load(dir, &address, OffsetDateTime::now_utc())?;`
pub fn load(
	dir: &Path,
	address: &WebAddress,
	now: OffsetDateTime,
) -> Result<(Arc<ServerConfig>, CertInfo), CertError> {
	let info: CertInfo = serde_json::from_slice(&fs::read(dir.join(INFO_FILE))?)
		.map_err(|error| CertError::Invalid(error.to_string()))?;
	if info.ip != *address.listen.ip() || info.hostname != address.hostname {
		let mut issued = info.ip.to_string();
		if let Some(hostname) = &info.hostname {
			issued.push_str(", ");
			issued.push_str(hostname);
		}
		return Err(CertError::OtherAddress { issued });
	}
	if info.not_after <= now.unix_timestamp() {
		return Err(CertError::Expired);
	}
	let invalid = |error: &dyn std::fmt::Display| CertError::Invalid(error.to_string());
	let cert = CertificateDer::from_pem_slice(&fs::read(dir.join(CERT_FILE))?)
		.map_err(|error| invalid(&error))?;
	let key = PrivateKeyDer::from_pem_slice(&fs::read(dir.join(KEY_FILE))?)
		.map_err(|error| invalid(&error))?;
	let provider = Arc::new(rustls::crypto::ring::default_provider());
	let mut tls = ServerConfig::builder_with_provider(provider)
		.with_protocol_versions(&[&rustls::version::TLS13])
		.map_err(|error| invalid(&error))?
		.with_no_client_auth()
		.with_single_cert(vec![cert], key)
		.map_err(|error| invalid(&error))?;
	tls.alpn_protocols = vec![b"http/1.1".to_vec()];
	Ok((Arc::new(tls), info))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::web::net::Ipv4Range;

	fn address(ip: &str, hostname: Option<&str>) -> WebAddress {
		WebAddress {
			listen: format!("{ip}:8443").parse().unwrap(),
			allow: vec![Ipv4Range::parse("192.168.0.0/24").unwrap()],
			hostname: hostname.map(str::to_owned),
		}
	}

	#[test]
	fn issued_cert_is_accepted_only_for_its_address() {
		let dir = tempfile::tempdir().unwrap();
		let now = OffsetDateTime::now_utc();
		let ip = "192.168.0.10";
		issue(ip.parse().unwrap(), None, now)
			.unwrap()
			.write(dir.path())
			.unwrap();
		assert!(load(dir.path(), &address(ip, None), now).is_ok());
		for other in [address("192.168.0.11", None), address(ip, Some("bot"))] {
			assert!(matches!(
				load(dir.path(), &other, now),
				Err(CertError::OtherAddress { .. })
			));
		}
		let late = now + Duration::days(VALID_DAYS + 1);
		assert!(matches!(
			load(dir.path(), &address(ip, None), late),
			Err(CertError::Expired)
		));
	}

	#[test]
	fn ca_key_is_not_written() {
		let dir = tempfile::tempdir().unwrap();
		let issued = issue(
			"192.168.0.10".parse().unwrap(),
			Some("bot"),
			OffsetDateTime::now_utc(),
		)
		.unwrap();
		issued.write(dir.path()).unwrap();
		let keys: Vec<String> = fs::read_dir(dir.path())
			.unwrap()
			.map(|entry| fs::read_to_string(entry.unwrap().path()).unwrap())
			.filter(|text| text.contains("PRIVATE KEY"))
			.collect();
		// サーバーの鍵だけがあり、それは認証局の証明書の鍵ではない
		assert_eq!(keys, vec![issued.key_pem.clone()]);
		let key = KeyPair::from_pem(&issued.key_pem).unwrap();
		let ca = CertificateDer::from_pem_slice(issued.ca_pem.as_bytes()).unwrap();
		let public = rcgen::PublicKeyData::der_bytes(&key).to_vec();
		assert!(!ca.windows(public.len()).any(|window| window == public));
	}

	#[test]
	fn server_certificate_has_no_common_name() {
		let issued = issue(
			"192.168.0.10".parse().unwrap(),
			None,
			OffsetDateTime::now_utc(),
		)
		.unwrap();
		let server = CertificateDer::from_pem_slice(issued.cert_pem.as_bytes()).unwrap();
		// CN の識別子は、発行者 (認証局) の名前の 1 つだけ
		let common_name = [0x06, 0x03, 0x55, 0x04, 0x03];
		let count = server
			.windows(common_name.len())
			.filter(|window| *window == common_name)
			.count();
		assert_eq!(count, 1);
	}

	#[test]
	fn missing_files_are_an_error() {
		let dir = tempfile::tempdir().unwrap();
		let now = OffsetDateTime::now_utc();
		assert!(matches!(
			load(dir.path(), &address("192.168.0.10", None), now),
			Err(CertError::Io(_))
		));
	}
}
