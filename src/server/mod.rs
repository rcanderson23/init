use std::io::ErrorKind;
use std::path::Path;

use axum::Router;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use tokio::net::UnixListener;

mod state;

pub async fn serve(socket_path: impl AsRef<Path>) -> crate::Result<()> {
    if let Err(e) = std::fs::remove_file(&socket_path)
        && e.kind() != ErrorKind::NotFound
    {
        return Err(e.into());
    }
    let Some(parent) = socket_path.as_ref().parent() else {
        return Err(std::io::Error::new(
            ErrorKind::NotFound,
            format!(
                "parent of path {} could not resolve",
                socket_path.as_ref().display()
            ),
        )
        .into());
    };
    std::fs::create_dir_all(parent)?;
    let listener = UnixListener::bind(&socket_path)?;

    let router = Router::new()
        .route("/service/{}/start", post(start))
        .with_state(state::State {});
    axum::serve(listener, router).await.unwrap();

    Ok(())
}

async fn start() -> Response {
    "ok".into_response()
}
