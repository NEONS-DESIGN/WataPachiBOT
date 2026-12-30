//! `watapachi-bot web-setup`: 管理画面のパスワードと証明書を作る。
//! - 置き場 (`data/web`) は、実行した利用者・SYSTEM・Administrators だけが読めるようにしてから書く
//! - 動いている Bot には、次の起動で効く
//!
//! 呼び出し方:
//! ```ignore
//! let report = run(Path::new("config.toml"), Path::new("data"), false, password, protect_dir)?;
//! ```

use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, Context as _};
use time::OffsetDateTime;

use super::auth::{hash_password, MAX_PASSWORD_BYTES, MIN_PASSWORD_CHARS};
use super::cert::{self, CA_FILE, INFO_FILE};
use super::{PASSWORD_FILE, WEB_DIR};
use crate::app::config_guard::replace_file;
use crate::config::Config;

/// SYSTEM と Administrators の SID (言語によって名前が変わるため、名前では指定しない)。
const TRUSTED_SIDS: [&str; 2] = ["*S-1-5-18", "*S-1-5-32-544"];
/// 中のファイルとディレクトリにも受け継ぐ、すべての権限。
const FULL_INHERITED: &str = "(OI)(CI)F";

/// 作った結果。
#[derive(Debug)]
pub struct SetupReport {
	/// 画面の URL
	pub url: String,
	/// 証明書を作ったときの、認証局の証明書の場所と指紋
	pub certificate: Option<(PathBuf, String)>,
}

/// パスワードの長さを確かめる。
///
/// # 引数
/// - `password`: 入力されたパスワード
///
/// # エラー
/// 短すぎる、長すぎる
///
/// # 例
/// `check_password(&password)?;`
pub fn check_password(password: &str) -> anyhow::Result<()> {
	if password.chars().count() < MIN_PASSWORD_CHARS {
		bail!("パスワードは {MIN_PASSWORD_CHARS} 文字以上にしてください");
	}
	if password.len() > MAX_PASSWORD_BYTES {
		bail!("パスワードが長すぎます");
	}
	Ok(())
}

/// パスワードのハッシュと証明書を作って書く。
///
/// # 引数
/// - `config`: config.toml。`[web]` の `listen` と `hostname` を証明書に使う (`enabled` は見ない)
/// - `state`: 記録の置き場
/// - `password_only`: パスワードだけを替えるか。証明書がまだ無ければ断る
/// - `password`: 新しいパスワード
/// - `protect`: 置き場を読める人を絞る処理 (`protect_dir`)
///
/// # 戻り値
/// 画面の URL と、作った証明書
///
/// # エラー
/// 設定が読めない、`[web]` が足りない、パスワードが短い、権限を絞れない、書けない。
/// 権限を絞れなければ何も書かない
///
/// # 例
/// `let report = run(config, state, false, &password, protect_dir)?;`
pub fn run(
	config: &Path,
	state: &Path,
	password_only: bool,
	password: &str,
	protect: impl Fn(&Path) -> anyhow::Result<()>,
) -> anyhow::Result<SetupReport> {
	let config = Config::load(config).context("設定を読めません")?;
	let address = config
		.web
		.parse()
		.context("先に config.toml の [web] に listen と allow を書いてください")?;
	check_password(password)?;
	let dir = state.join(WEB_DIR);
	if password_only && !dir.join(INFO_FILE).exists() {
		bail!("証明書がありません。--password-only を付けずに実行してください");
	}
	std::fs::create_dir_all(&dir).context("置き場を作れません")?;
	protect(&dir)?;
	let hash = hash_password(password).context("パスワードのハッシュを作れません")?;
	replace_file(&dir.join(PASSWORD_FILE), hash.as_bytes()).context("パスワードを書けません")?;
	let certificate = if password_only {
		None
	} else {
		let issued = cert::issue(
			*address.listen.ip(),
			address.hostname.as_deref(),
			OffsetDateTime::now_utc(),
		)?;
		issued.write(&dir).context("証明書を書けません")?;
		Some((dir.join(CA_FILE), issued.info.fingerprint))
	};
	Ok(SetupReport {
		url: format!("https://{}/", address.listen),
		certificate,
	})
}

/// ディレクトリを、実行した利用者・SYSTEM・Administrators だけが読み書きできるようにする。
///
/// # 引数
/// - `dir`: 対象のディレクトリ
///
/// # エラー
/// 利用者の SID を得られない、icacls が失敗した
///
/// # 例
/// `protect_dir(Path::new("data/web"))?;`
pub fn protect_dir(dir: &Path) -> anyhow::Result<()> {
	let account = format!("*{}", own_sid()?);
	let mut command = Command::new("icacls");
	command.arg(dir).arg("/inheritance:r").arg("/grant:r");
	for who in [account.as_str()].into_iter().chain(TRUSTED_SIDS) {
		command.arg(format!("{who}:{FULL_INHERITED}"));
	}
	let output = command.output().context("icacls を実行できません")?;
	if !output.status.success() {
		bail!(
			"置き場を読める人を絞れません (icacls の終了コード {:?})",
			output.status.code()
		);
	}
	Ok(())
}

/// 実行した利用者の SID を返す。
///
/// - 環境変数の `USERDOMAIN` は、SSH のセッションでは実際のアカウントのドメインと違うことがあるため使わない
///
/// # エラー
/// whoami を実行できない、出力に SID が無い
///
/// # 例
/// `let account = format!("*{}", own_sid()?);`
fn own_sid() -> anyhow::Result<String> {
	let output = Command::new("whoami")
		.args(["/user", "/fo", "csv", "/nh"])
		.output()
		.context("whoami を実行できません")?;
	// 名前は環境の文字コードで出るため、ASCII だけの SID の部分を見る
	let text = String::from_utf8_lossy(&output.stdout);
	text.split('"')
		.find(|part| {
			part.starts_with("S-1-") && part[2..].bytes().all(|b| b.is_ascii_digit() || b == b'-')
		})
		.map(str::to_owned)
		.context("利用者の SID を得られません")
}

#[cfg(test)]
mod tests {
	use std::fs;

	use super::*;

	const PASSWORD: &str = "correct horse battery";

	/// `[web]` を書いた設定を置く。
	fn setup(listen: &str) -> tempfile::TempDir {
		let dir = tempfile::tempdir().unwrap();
		let text = include_str!("../../config.example.toml")
			.replace("listen = \"\" ", &format!("listen = \"{listen}\" "))
			.replace("allow = [] ", "allow = [\"192.168.0.0/24\"] ");
		fs::write(dir.path().join("config.toml"), text).unwrap();
		dir
	}

	fn run_in(dir: &Path, password_only: bool, password: &str) -> anyhow::Result<SetupReport> {
		run(
			&dir.join("config.toml"),
			&dir.join("data"),
			password_only,
			password,
			|_| Ok(()),
		)
	}

	#[test]
	fn writes_the_password_and_the_certificate() {
		let dir = setup("192.168.0.10:8443");
		let report = run_in(dir.path(), false, PASSWORD).unwrap();
		assert_eq!(report.url, "https://192.168.0.10:8443/");
		let web = dir.path().join("data").join(WEB_DIR);
		let hash = fs::read_to_string(web.join(PASSWORD_FILE)).unwrap();
		assert!(hash.starts_with("$argon2id$"));
		assert!(!hash.contains(PASSWORD));

		let before = fs::read(web.join(CA_FILE)).unwrap();
		let report = run_in(dir.path(), true, "another long password").unwrap();
		assert!(report.certificate.is_none());
		assert_eq!(fs::read(web.join(CA_FILE)).unwrap(), before);
		assert_ne!(fs::read_to_string(web.join(PASSWORD_FILE)).unwrap(), hash);
	}

	#[test]
	fn refuses_without_listen_or_with_a_short_password() {
		let dir = setup("");
		assert!(run_in(dir.path(), false, PASSWORD).is_err());
		let dir = setup("192.168.0.10:8443");
		assert!(run_in(dir.path(), false, "short").is_err());
		assert!(run_in(dir.path(), true, PASSWORD).is_err());
		assert!(!dir
			.path()
			.join("data")
			.join(WEB_DIR)
			.join(PASSWORD_FILE)
			.exists());
	}

	#[test]
	fn nothing_is_written_when_the_directory_cannot_be_protected() {
		let dir = setup("192.168.0.10:8443");
		let result = run(
			&dir.path().join("config.toml"),
			&dir.path().join("data"),
			false,
			PASSWORD,
			|_| bail!("だめ"),
		);
		assert!(result.is_err());
		let web = dir.path().join("data").join(WEB_DIR);
		assert_eq!(fs::read_dir(web).unwrap().count(), 0);
	}

	#[test]
	fn protected_directory_is_closed_to_other_users() {
		let dir = tempfile::tempdir().unwrap();
		protect_dir(dir.path()).unwrap();
		fs::write(dir.path().join("a"), "x").unwrap();
		let output = Command::new("icacls")
			.arg(dir.path().join("a"))
			.output()
			.unwrap();
		// 1 行目はファイル名に続けて最初の権限が出る。受け継いだ 3 件だけがあること
		let text = String::from_utf8_lossy(&output.stdout);
		assert_eq!(text.matches("(I)(F)").count(), 3, "{text}");
		assert_eq!(text.matches("(I)").count(), 3, "{text}");
	}
}
