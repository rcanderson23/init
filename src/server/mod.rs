use std::io::ErrorKind;
use std::path::Path;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use serde::Serialize;
use serde_json::json;
use tokio::net::UnixListener;
use tracing::info;

use crate::api::start::StartRequest;
use crate::api::status::Status;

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
        .route("/service/start", post(start))
        .with_state(state::State {});
    info!("listening on {}", socket_path.as_ref().display());
    axum::serve(listener, router).await.unwrap();

    Ok(())
}

#[derive(Debug, Serialize)]
enum ApiError {
    InvalidSpec,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (code, message) = match self {
            ApiError::InvalidSpec => (StatusCode::BAD_REQUEST, "service spec supplied is invalid"),
        };
        (code, Json(json!({ "error": message}))).into_response()
    }
}

async fn start(
    State(state): State<state::State>,
    Json(req): Json<StartRequest>,
) -> Result<Json<Status>, ApiError> {
    info!("starting service {}", req.name);

    Ok(Json(Status {
        pid: Some(3),
        state: crate::api::status::State::Starting,
    }))
}
