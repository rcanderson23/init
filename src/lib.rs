pub mod api;
pub mod client;
pub mod error;
pub mod server;
pub mod services;
pub mod terminal;

pub type Result<T> = std::result::Result<T, error::Error>;
