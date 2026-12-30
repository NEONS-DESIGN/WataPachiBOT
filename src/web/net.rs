//! 管理画面の接続元の範囲。
//! - LAN と本機の中だけを扱う。IPv6 は扱わない
//!
//! 呼び出し方:
//! ```
//! use watapachi_bot::web::net::Ipv4Range;
//! let lan = Ipv4Range::parse("192.168.0.0/24").unwrap();
//! assert!(lan.contains("192.168.0.2".parse().unwrap()));
//! assert!(lan.is_local());
//! ```

use std::net::Ipv4Addr;

/// 範囲の長さを省いたときの値 (1 つのアドレス)。
const SINGLE: u8 = 32;
/// プライベートアドレスとループバックの範囲。
const LOCAL_RANGES: [(Ipv4Addr, u8); 4] = [
	(Ipv4Addr::new(10, 0, 0, 0), 8),
	(Ipv4Addr::new(172, 16, 0, 0), 12),
	(Ipv4Addr::new(192, 168, 0, 0), 16),
	(Ipv4Addr::new(127, 0, 0, 0), 8),
];

/// IPv4 アドレスの範囲 (CIDR)。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ipv4Range {
	base: u32,
	prefix: u8,
}

impl Ipv4Range {
	/// 始まりのアドレスと長さから作る。長さより後ろのビットは 0 にする。
	fn new(addr: Ipv4Addr, prefix: u8) -> Self {
		Self {
			base: u32::from(addr) & mask(prefix),
			prefix,
		}
	}

	/// `192.168.0.0/24` か、1 つのアドレス (`192.168.0.2`) を読む。
	///
	/// # 引数
	/// - `text`: 範囲の文字列
	///
	/// # 戻り値
	/// 範囲。書式に合わなければ None
	///
	/// # 例
	/// `let range = Ipv4Range::parse("192.168.0.0/24")?;`
	pub fn parse(text: &str) -> Option<Self> {
		let (addr, prefix) = match text.split_once('/') {
			Some((addr, prefix)) => (addr, prefix.parse().ok()?),
			None => (text, SINGLE),
		};
		if prefix > SINGLE {
			return None;
		}
		Some(Self::new(addr.parse().ok()?, prefix))
	}

	/// アドレスが範囲に入るか。
	///
	/// # 例
	/// `if !range.contains(peer) { return; }`
	pub fn contains(&self, addr: Ipv4Addr) -> bool {
		u32::from(addr) & mask(self.prefix) == self.base
	}

	/// 範囲の全体が、1 つのプライベートアドレスの範囲かループバックに収まるか。
	///
	/// # 例
	/// `assert!(!Ipv4Range::parse("0.0.0.0/0").unwrap().is_local());`
	pub fn is_local(&self) -> bool {
		LOCAL_RANGES.iter().any(|&(addr, prefix)| {
			self.prefix >= prefix && Self::new(addr, prefix).contains(Ipv4Addr::from(self.base))
		})
	}
}

/// 1 つのアドレスがプライベートアドレスかループバックか。
///
/// # 例
/// `assert!(is_local_address("192.168.0.10".parse().unwrap()));`
pub fn is_local_address(addr: Ipv4Addr) -> bool {
	Ipv4Range::new(addr, SINGLE).is_local()
}

/// 範囲の長さから、先頭のビットの印を作る。
fn mask(prefix: u8) -> u32 {
	u32::MAX
		.checked_shl(u32::from(SINGLE - prefix))
		.unwrap_or(0)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn local_ranges_are_recognized() {
		for (text, local) in [
			("192.168.0.0/24", true),
			("192.168.0.0/16", true),
			("10.0.0.0/8", true),
			("172.16.0.0/12", true),
			("172.31.255.1", true),
			("127.0.0.1", true),
			("0.0.0.0/0", false),
			("192.0.0.0/8", false),
			("192.168.0.0/15", false),
			("172.32.0.0/16", false),
			("8.8.8.0/24", false),
			("0.0.0.0", false),
			("169.254.1.0/24", false),
		] {
			assert_eq!(Ipv4Range::parse(text).unwrap().is_local(), local, "{text}");
		}
	}

	#[test]
	fn contains_uses_the_prefix() {
		let lan = Ipv4Range::parse("192.168.0.7/24").unwrap();
		assert!(lan.contains(Ipv4Addr::new(192, 168, 0, 255)));
		assert!(!lan.contains(Ipv4Addr::new(192, 168, 1, 0)));
		assert!(!Ipv4Range::parse("192.168.0.2")
			.unwrap()
			.contains(Ipv4Addr::new(192, 168, 0, 3)));
	}

	#[test]
	fn bad_text_is_rejected() {
		for text in [
			"",
			"abc",
			"192.168.0.0/33",
			"192.168.0/24",
			"::1",
			"192.168.0.0/",
			"192.168.0.0/-1",
		] {
			assert_eq!(Ipv4Range::parse(text), None, "{text}");
		}
	}
}
