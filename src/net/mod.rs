//! 利用者が渡した URL を取りに行くための通信の部品。
//! - `guard`: LAN や loopback などの公開されていないアドレスへ要求を送らない HTTP の Client

pub mod guard;
