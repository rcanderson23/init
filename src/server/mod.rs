use std::{io::ErrorKind, path::Path};

use axum::{Json, Router, extract::State as AxumState, routing::post};
use tokio::net::UnixListener;
use tracing::info;

use crate::{
    api::{service::Status, start::StartRequest},
    server::error::ApiError,
    services::manager::ManagerHandle,
};

mod error;
mod state;

pub async fn serve(
    socket_path: impl AsRef<Path>,
    manager_handle: ManagerHandle,
) -> crate::Result<()> {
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
        .route("/service/start", post(start))
        .with_state(state::State { manager_handle });
    info!("listening on {}", socket_path.as_ref().display());
    axum::serve(listener, router).await.unwrap();

    Ok(())
}

async fn start(
    AxumState(mut state): AxumState<state::State>,
    Json(req): Json<StartRequest>,
) -> Result<Json<Status>, ApiError> {
    info!("starting service {}", req.name);

    let status = state
        .manager_handle
        .start(req.name, req.spec)
        .await
        .map_err(|e| error::ApiError::StartFailure(e.to_string()))?;

    Ok(Json(status))
}
