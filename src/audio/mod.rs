//! 再生入力。
//! - `access` がボイスチャンネルへの参加の前の確認 (権限と満員)
//! - `backend` が音声処理を隠す trait
//! - `limits` が音声の呼び出しの上限時間 (内側のバックエンドと外側のアクターの入れ子)
//! - `ranged` が Range 要求で読む入力と予備の入力が共有する型 (設定・エラー・取り消し・失敗の記録) と小さな部品
//! - `chunked::ChunkedRequest` が通常の再生に使う入力。小さな Range 要求で読み、シークできる
//! - `first_chunk` が接続の待ちの間に取り始める曲の最初のチャンクと、その預かり
//! - `hls` が SoundCloud の HLS の一覧の読み取りと断片の目録 (断片化していない MP4 への組み直し)
//! - `pipe::PipeInput` が予備の入力。yt-dlp の標準出力を読み、シークできない
//! - `songbird_backend` が Songbird による `AudioBackend` の実装
//! - `watch` が入力の読み取りの見張り (ミキサーが取得の待ちで止まっているか)

pub mod access;
pub mod backend;
pub mod chunked;
pub mod first_chunk;
pub mod hls;
pub mod limits;
pub mod pipe;
pub mod pipe_work;
pub mod ranged;
pub mod songbird_backend;
pub mod watch;
