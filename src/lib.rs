pub mod api;
pub mod client;
pub mod error;
pub mod server;
pub mod services;

pub type Result<T> = std::result::Result<T, error::Error>;
