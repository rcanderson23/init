use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;
use serde_json::json;

use crate::api::service::ServiceName;

#[derive(Debug, Serialize)]
pub enum ApiError {
    StartFailure(String),
    NotFound(ServiceName),
    Internal,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (code, message) = match self {
            ApiError::StartFailure(msg) => (StatusCode::BAD_REQUEST, msg),
            ApiError::NotFound(s) => (StatusCode::NOT_FOUND, format!("{s} not found")),
            ApiError::Internal => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal server error".to_string(),
            ),
        };
        (code, Json(json!({ "error": message}))).into_response()
    }
}
