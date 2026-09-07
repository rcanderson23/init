use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;
use serde_json::json;

#[derive(Debug, Serialize)]
pub enum ApiError {
    InvalidSpec,
    StartFailure(String),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (code, message) = match self {
            ApiError::InvalidSpec => (
                StatusCode::BAD_REQUEST,
                "service spec supplied is invalid".to_string(),
            ),
            ApiError::StartFailure(msg) => (StatusCode::BAD_REQUEST, msg),
        };
        (code, Json(json!({ "error": message}))).into_response()
    }
}
