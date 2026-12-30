//! 管理画面のログイン。
//! - パスワードは Argon2id のハッシュと照合する。照合は同時に 1 件だけ、専用のスレッドで行う
//!   (連打されても、音声の処理に使う CPU とメモリを奪わせないため)
//! - 同じアドレスから続けて失敗したら締め出し、その後も失敗するたびに時間を倍にする。全体の失敗の数にも上限を置く
//! - ログインの印はメモリだけに持つ。Bot を起動し直すと、すべてログインし直しになる
//!
//! 呼び出し方:
//! ```ignore
//! let auth = Authenticator::new(hash);
//! let token = auth.login(peer, password).await?;
//! let csrf = auth.session(&token);
//! ```

use std::collections::{HashMap, VecDeque};
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use argon2::password_hash::phc::PasswordHash;
use argon2::password_hash::{PasswordHasher as _, PasswordVerifier as _};
use argon2::Argon2;
use tokio::sync::Semaphore;
use tokio::time::Instant;

/// パスワードの長さの下限 (文字)。
pub const MIN_PASSWORD_CHARS: usize = 12;
/// パスワードの長さの上限 (バイト)。長い入力の照合に時間を使わせない
pub const MAX_PASSWORD_BYTES: usize = 1024;
/// 締め出すまでの、続けての失敗の数。
const FAILURES_BEFORE_LOCK: u32 = 5;
/// 最初の締め出しの時間。
const FIRST_LOCK: Duration = Duration::from_secs(60);
/// 締め出しの時間の上限。
const MAX_LOCK: Duration = Duration::from_secs(15 * 60);
/// 締め出しの時間を倍にする回数の上限 (これより先は `MAX_LOCK` に達している)。
const MAX_DOUBLINGS: u32 = 4;
/// 失敗を忘れるまでの時間。
const FORGET_AFTER: Duration = Duration::from_secs(60 * 60);
/// 全体の失敗を数える間隔と、その間の上限。
const GLOBAL_WINDOW: Duration = Duration::from_secs(60);
const GLOBAL_FAILURES: usize = 20;
/// 最後の操作 (ログインか、変更を伴う要求) から、ログインの印が切れるまでの時間。
const IDLE_LIMIT: Duration = Duration::from_secs(12 * 60 * 60);
/// ログインから、使っていても印が切れるまでの時間。
const ABSOLUTE_LIMIT: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// 同時に持つログインの印の数。
const MAX_SESSIONS: usize = 10;
/// 印と合言葉の長さ (バイト)。
const TOKEN_BYTES: usize = 32;

/// ログインできなかった理由。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LoginError {
	/// パスワードが違う
	#[error("パスワードが違います")]
	WrongPassword,
	/// 失敗が続いたため、しばらく受け付けない
	#[error("失敗が続いたため、しばらくログインできません")]
	Locked {
		/// 受け付けるまでの時間
		retry_after: Duration,
	},
	/// 照合できない (ハッシュが壊れているなど)
	#[error("パスワードを照合できません")]
	Unavailable,
}

/// ログインの結果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Login {
	/// Cookie に入れる印
	pub token: String,
	/// 変更を伴う要求のヘッダーに入れる合言葉
	pub csrf: String,
}

/// 1 つのアドレスの失敗の記録。
struct Failure {
	count: u32,
	last: Instant,
	locked_until: Option<Instant>,
}

/// 1 つのログイン。
struct Session {
	csrf: String,
	created: Instant,
	last_used: Instant,
}

impl Session {
	/// 期限が切れているか。
	fn expired(&self, now: Instant) -> bool {
		now.duration_since(self.last_used) >= IDLE_LIMIT
			|| now.duration_since(self.created) >= ABSOLUTE_LIMIT
	}
}

#[derive(Default)]
struct State {
	failures: HashMap<Ipv4Addr, Failure>,
	/// 全体の失敗の時刻 (`GLOBAL_WINDOW` の間)
	recent: VecDeque<Instant>,
	sessions: HashMap<String, Session>,
}

impl State {
	/// 古い記録を消す。
	fn forget(&mut self, now: Instant) {
		self.failures.retain(|_, failure| {
			now.duration_since(failure.last) < FORGET_AFTER
				|| failure.locked_until.is_some_and(|until| until > now)
		});
		while self
			.recent
			.front()
			.is_some_and(|at| now.duration_since(*at) >= GLOBAL_WINDOW)
		{
			self.recent.pop_front();
		}
		self.sessions.retain(|_, session| !session.expired(now));
	}

	/// 受け付けるまでの時間。受け付けてよければ None。
	fn wait(&self, peer: Ipv4Addr, now: Instant) -> Option<Duration> {
		let own = self
			.failures
			.get(&peer)
			.and_then(|failure| failure.locked_until)
			.filter(|until| *until > now)
			.map(|until| until - now);
		let global = (self.recent.len() >= GLOBAL_FAILURES)
			.then(|| self.recent.front())
			.flatten()
			.map(|first| (*first + GLOBAL_WINDOW).saturating_duration_since(now));
		own.max(global)
	}

	/// 失敗を数え、上限に達していれば締め出す。
	fn fail(&mut self, peer: Ipv4Addr, now: Instant) {
		self.recent.push_back(now);
		let failure = self.failures.entry(peer).or_insert(Failure {
			count: 0,
			last: now,
			locked_until: None,
		});
		failure.count = failure.count.saturating_add(1);
		failure.last = now;
		if failure.count >= FAILURES_BEFORE_LOCK {
			let doublings = (failure.count - FAILURES_BEFORE_LOCK).min(MAX_DOUBLINGS);
			failure.locked_until = Some(now + (FIRST_LOCK * 2u32.pow(doublings)).min(MAX_LOCK));
		}
	}
}

/// ログインの受付。
pub struct Authenticator {
	hash: String,
	/// 照合を同時に 1 件に絞る
	verifying: Arc<Semaphore>,
	state: Mutex<State>,
}

impl Authenticator {
	/// 受付を作る。
	///
	/// # 引数
	/// - `hash`: `hash_password` で作ったハッシュ
	///
	/// # エラー
	/// ハッシュの書式が違う
	///
	/// # 例
	/// `let auth = Authenticator::new(fs::read_to_string(path)?.trim().to_owned())?;`
	pub fn new(hash: String) -> Result<Self, LoginError> {
		if PasswordHash::new(&hash).is_err() {
			return Err(LoginError::Unavailable);
		}
		Ok(Self {
			hash,
			verifying: Arc::new(Semaphore::new(1)),
			state: Mutex::new(State::default()),
		})
	}

	/// 状態のロック。汚染されていても中身は使い続ける。
	fn lock(&self) -> MutexGuard<'_, State> {
		self.state.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// 締め出しの最中か。
	///
	/// # 例
	/// `if auth.is_locked(peer) { /* 締め出したことを記録する */ }`
	pub fn is_locked(&self, peer: Ipv4Addr) -> bool {
		self.check_lock(peer).is_err()
	}

	/// 締め出しの最中なら、その残りの時間を返す。
	fn check_lock(&self, peer: Ipv4Addr) -> Result<(), LoginError> {
		let now = Instant::now();
		let mut state = self.lock();
		state.forget(now);
		match state.wait(peer, now) {
			Some(retry_after) => Err(LoginError::Locked { retry_after }),
			None => Ok(()),
		}
	}

	/// パスワードを照合し、合えばログインの印を作る。
	///
	/// # 引数
	/// - `peer`: 接続元
	/// - `password`: 入力されたパスワード
	///
	/// # 戻り値
	/// ログインの印と合言葉
	///
	/// # エラー
	/// パスワードが違う、締め出しの最中、照合できない
	///
	/// # 例
	/// `let login = auth.login(peer, password).await?;`
	pub async fn login(&self, peer: Ipv4Addr, password: String) -> Result<Login, LoginError> {
		self.check_lock(peer)?;
		let turn = Arc::clone(&self.verifying)
			.acquire_owned()
			.await
			.map_err(|_| LoginError::Unavailable)?;
		// 順番を待つ間に、同じアドレスの別の失敗で締め出されていれば照合しない
		self.check_lock(peer)?;
		let hash = self.hash.clone();
		// 順番の許可は照合の処理に預け、結果と一緒に受け取る。待つ側が居なくなっても照合が終わるまで、
		// 居れば下で失敗を数え終えるまで、次の照合を始めさせない (数える前の隙に余分に試させないため)
		let (matched, _turn) = tokio::task::spawn_blocking(move || {
			let matched = password.len() <= MAX_PASSWORD_BYTES && verify(&password, &hash);
			(matched, turn)
		})
		.await
		.map_err(|_| LoginError::Unavailable)?;
		let now = Instant::now();
		let mut state = self.lock();
		if !matched {
			state.fail(peer, now);
			return Err(LoginError::WrongPassword);
		}
		state.failures.remove(&peer);
		while state.sessions.len() >= MAX_SESSIONS {
			let oldest = state
				.sessions
				.iter()
				.min_by_key(|(_, session)| session.last_used)
				.map(|(token, _)| token.clone());
			match oldest {
				Some(token) => state.sessions.remove(&token),
				None => break,
			};
		}
		let login = Login {
			token: random_token(),
			csrf: random_token(),
		};
		state.sessions.insert(
			login.token.clone(),
			Session {
				csrf: login.csrf.clone(),
				created: now,
				last_used: now,
			},
		);
		Ok(login)
	}

	/// ログインの印が有効なら、その合言葉を返す。
	///
	/// - 期限は延ばさない (画面の自動の更新で、離席の間もログインが続かないように)。延ばすのは `touch`
	///
	/// # 引数
	/// - `token`: Cookie の印
	///
	/// # 戻り値
	/// 合言葉。印が無い、または期限切れなら None
	///
	/// # 例
	/// `let Some(csrf) = auth.session(token) else { return unauthorized(); };`
	pub fn session(&self, token: &str) -> Option<String> {
		let now = Instant::now();
		let mut state = self.lock();
		if state
			.sessions
			.get(token)
			.is_some_and(|session| session.expired(now))
		{
			state.sessions.remove(token);
		}
		state
			.sessions
			.get(token)
			.map(|session| session.csrf.clone())
	}

	/// 利用者が操作したことを記録し、使われない間の期限を延ばす。印が無ければ何もしない。
	///
	/// # 引数
	/// - `token`: `session` で有効と確かめた Cookie の印
	///
	/// # 例
	/// `auth.touch(token);`
	pub fn touch(&self, token: &str) {
		if let Some(session) = self.lock().sessions.get_mut(token) {
			session.last_used = Instant::now();
		}
	}

	/// ログインの印を捨てる。
	///
	/// # 例
	/// `auth.logout(token);`
	pub fn logout(&self, token: &str) {
		self.lock().sessions.remove(token);
	}
}

/// 予測できない印を 16 進で作る。
fn random_token() -> String {
	let bytes: [u8; TOKEN_BYTES] = rand::random();
	bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// パスワードがハッシュと合うか。
fn verify(password: &str, hash: &str) -> bool {
	PasswordHash::new(hash).is_ok_and(|parsed| {
		Argon2::default()
			.verify_password(password.as_bytes(), &parsed)
			.is_ok()
	})
}

/// パスワードのハッシュを作る (Argon2id、塩は乱数)。
///
/// # 引数
/// - `password`: パスワード。長さの確認は呼び出し側で済ませる
///
/// # エラー
/// 乱数を得られないなど
///
/// # 例
/// `let hash = hash_password("correct horse battery")?;`
pub fn hash_password(password: &str) -> Result<String, LoginError> {
	Argon2::default()
		.hash_password(password.as_bytes())
		.map(|hash| hash.to_string())
		.map_err(|_| LoginError::Unavailable)
}

#[cfg(test)]
mod tests {
	use super::*;

	const PEER: Ipv4Addr = Ipv4Addr::new(192, 168, 0, 2);
	const GOOD: &str = "correct horse battery";

	fn auth() -> Authenticator {
		Authenticator::new(hash_password(GOOD).unwrap()).unwrap()
	}

	/// 照合を通さずに失敗を数える (Argon2 の時間を使わない)。
	fn fail(auth: &Authenticator, peer: Ipv4Addr) {
		auth.lock().fail(peer, Instant::now());
	}

	fn wait(auth: &Authenticator, peer: Ipv4Addr) -> Option<Duration> {
		match auth.check_lock(peer) {
			Err(LoginError::Locked { retry_after }) => Some(retry_after),
			_ => None,
		}
	}

	#[tokio::test]
	async fn only_the_right_password_logs_in() {
		let auth = auth();
		assert_eq!(
			auth.login(PEER, "wrong".to_owned()).await,
			Err(LoginError::WrongPassword)
		);
		assert_eq!(
			auth.login(PEER, "x".repeat(MAX_PASSWORD_BYTES + 1)).await,
			Err(LoginError::WrongPassword)
		);
		let login = auth.login(PEER, GOOD.to_owned()).await.unwrap();
		assert_eq!(auth.session(&login.token), Some(login.csrf.clone()));
		assert_ne!(login.token, login.csrf);
		assert_eq!(auth.session("other"), None);
		auth.logout(&login.token);
		assert_eq!(auth.session(&login.token), None);
	}

	#[test]
	fn broken_hash_is_refused() {
		assert!(Authenticator::new("plain text".to_owned()).is_err());
	}

	#[tokio::test(start_paused = true)]
	async fn lockout_doubles_and_caps() {
		let auth = auth();
		for _ in 0..4 {
			fail(&auth, PEER);
		}
		assert_eq!(wait(&auth, PEER), None);
		for secs in [60, 120, 240, 480, 900, 900] {
			fail(&auth, PEER);
			assert_eq!(wait(&auth, PEER), Some(Duration::from_secs(secs)));
			// ほかのアドレスは締め出さない
			assert_eq!(wait(&auth, Ipv4Addr::new(192, 168, 0, 3)), None);
			tokio::time::advance(Duration::from_secs(secs)).await;
			assert_eq!(wait(&auth, PEER), None);
		}
		tokio::time::advance(FORGET_AFTER).await;
		assert_eq!(wait(&auth, PEER), None);
		fail(&auth, PEER);
		assert_eq!(wait(&auth, PEER), None);
	}

	#[tokio::test(start_paused = true)]
	async fn locked_peer_cannot_use_the_right_password() {
		let auth = auth();
		for _ in 0..FAILURES_BEFORE_LOCK {
			fail(&auth, PEER);
		}
		assert!(matches!(
			auth.login(PEER, GOOD.to_owned()).await,
			Err(LoginError::Locked { .. })
		));
	}

	/// 同時に送られても、締め出しまでに照合するのは決まった回数だけであること。
	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn parallel_attempts_cannot_exceed_the_limit() {
		let auth = Arc::new(auth());
		let attempts: Vec<_> = (0..20)
			.map(|_| {
				let auth = Arc::clone(&auth);
				tokio::spawn(async move { auth.login(PEER, "wrong".to_owned()).await })
			})
			.collect();
		let mut tried = 0;
		for attempt in attempts {
			if attempt.await.unwrap() == Err(LoginError::WrongPassword) {
				tried += 1;
			}
		}
		assert_eq!(tried, FAILURES_BEFORE_LOCK);
	}

	#[tokio::test(start_paused = true)]
	async fn global_limit_holds_across_addresses() {
		let auth = auth();
		for host in 0..GLOBAL_FAILURES {
			fail(&auth, Ipv4Addr::new(192, 168, 1, host as u8));
		}
		assert_eq!(wait(&auth, PEER), Some(GLOBAL_WINDOW));
		tokio::time::advance(GLOBAL_WINDOW).await;
		assert_eq!(wait(&auth, PEER), None);
	}

	#[tokio::test]
	async fn sessions_expire_and_are_limited() {
		let auth = auth();
		let first = auth.login(PEER, GOOD.to_owned()).await.unwrap();
		tokio::time::pause();
		// 操作を続けていれば 12 時間を過ぎても切れず、7 日で切れる
		for _ in 0..13 {
			tokio::time::advance(IDLE_LIMIT - Duration::from_secs(1)).await;
			assert!(auth.session(&first.token).is_some());
			auth.touch(&first.token);
		}
		tokio::time::advance(IDLE_LIMIT - Duration::from_secs(1)).await;
		tokio::time::advance(Duration::from_secs(60)).await;
		assert_eq!(auth.session(&first.token), None);
		tokio::time::resume();

		let mut tokens = Vec::new();
		for _ in 0..=MAX_SESSIONS {
			tokens.push(auth.login(PEER, GOOD.to_owned()).await.unwrap().token);
		}
		assert_eq!(auth.session(&tokens[0]), None);
		assert!(auth.session(&tokens[1]).is_some());
	}
}
