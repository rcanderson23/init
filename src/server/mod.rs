use std::{io::ErrorKind, path::Path};

use axum::{
    Json, Router,
    extract::{Path as AxumPath, State as AxumState},
    routing::{get, post},
};
use tokio::net::UnixListener;
use tracing::info;

use crate::{
    api::{
        service::{ServiceName, Status},
        start::StartRequest,
    },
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
        .route("/service/{name}/status", get(get_service))
        .route("/service/{name}/stop", post(stop_service))
        .with_state(state::State { manager_handle });
    info!("listening on {}", socket_path.as_ref().display());
    axum::serve(listener, router).await.unwrap();

    Ok(())
}

async fn start(
    AxumState(state): AxumState<state::State>,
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

async fn get_service(
    AxumPath(name): AxumPath<ServiceName>,
    AxumState(state): AxumState<state::State>,
) -> Result<Json<Status>, ApiError> {
    info!("getting service {name}");

    let Some(status) = state
        .manager_handle
        .get(name.clone())
        .await
        .map_err(|_| error::ApiError::Internal)?
    else {
        return Err(ApiError::NotFound(name));
    };

    Ok(Json(status))
}

async fn stop_service(
    AxumPath(name): AxumPath<ServiceName>,
    AxumState(state): AxumState<state::State>,
) -> Result<Json<Status>, ApiError> {
    info!("stopping service {name}");

    let Some(status) = state
        .manager_handle
        .stop(name.clone())
        .await
        .map_err(|_| error::ApiError::Internal)?
    else {
        return Err(ApiError::NotFound(name));
    };

    Ok(Json(status))
}
