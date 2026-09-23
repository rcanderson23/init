use std::{io::ErrorKind, path::Path};

use axum::{
    Json, Router,
    body::Body,
    extract::{Path as AxumPath, Query, Request, State as AxumState},
    response::Response,
    routing::{delete, get, post},
};
use hyper::{StatusCode, header};
use hyper_util::rt::TokioIo;
use tokio::{io::AsyncWriteExt, net::UnixListener};
use tracing::{error, info};

use crate::{
    api::{
        attach::{RequestFrame, ResponseFrame, TermSize, read_client_frame},
        service::{Service, ServiceName, ServiceStatus},
    },
    server::error::ApiError,
    services::manager::ManagerHandle,
    terminal::{ClientControl, ServerAttachment, ServerFrame},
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
        .route("/service/{name}/attach", post(attach_service))
        .route("/service/{name}", delete(delete_service))
        .with_state(state::State { manager_handle });
    info!("listening on {}", socket_path.as_ref().display());
    axum::serve(listener, router).await.unwrap();

    Ok(())
}

async fn start(
    AxumState(state): AxumState<state::State>,
    Json(req): Json<Service>,
) -> Result<Json<ServiceStatus>, ApiError> {
    info!("starting service {}", req.metadata.name);

    let status = state
        .manager_handle
        .start(req)
        .await
        .map_err(|e| error::ApiError::StartFailure(e.to_string()))?;

    Ok(Json(status))
}

async fn get_service(
    AxumPath(name): AxumPath<ServiceName>,
    AxumState(state): AxumState<state::State>,
) -> Result<Json<ServiceStatus>, ApiError> {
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
) -> Result<Json<ServiceStatus>, ApiError> {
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

async fn delete_service(
    AxumPath(name): AxumPath<ServiceName>,
    AxumState(state): AxumState<state::State>,
) -> Result<Json<()>, ApiError> {
    info!("deleting service {name}");

    let Some(resp) = state
        .manager_handle
        .delete(name.clone())
        .await
        .map_err(|_| error::ApiError::Internal)?
    else {
        return Err(ApiError::NotFound(name));
    };

    Ok(Json(resp))
}

async fn attach_service(
    AxumPath(name): AxumPath<ServiceName>,
    Query(term_size): Query<TermSize>,
    AxumState(state): AxumState<state::State>,
    mut request: Request,
) -> Result<Response<Body>, ApiError> {
    let attachment = state
        .manager_handle
        .attach(name.clone(), term_size)
        .await
        .map_err(|e| match e {
            crate::error::Error::ServiceTerminated => ApiError::ServiceNotRunning,
            crate::error::Error::ActiveAttachment => ApiError::ActiveAttachment,
            crate::error::Error::ServiceNotFound => ApiError::NotFound(name.clone()),
            crate::error::Error::NoPty => ApiError::NoPty,
            _ => ApiError::Internal,
        })?;
    let upgraded = hyper::upgrade::on(&mut request);
    tokio::spawn(async move {
        match upgraded.await {
            Ok(upgraded) => {
                info!(%name, "client connected to pty");
                drive_pty_attachment(TokioIo::new(upgraded), attachment).await;
            }
            Err(e) => error!(%e, "failed to upgrade attach connection"),
        }
    });

    Ok(axum::response::Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::CONNECTION, header::UPGRADE)
        .header(header::UPGRADE, "init-pty")
        .body(axum::body::Body::empty())
        .unwrap())
}

// TODO: refactor to return a result which should allow for better/cleaner observability
async fn drive_pty_attachment(
    stream: TokioIo<hyper::upgrade::Upgraded>,
    mut attachment: ServerAttachment,
) {
    let (mut reader, mut writer) = tokio::io::split(stream);

    loop {
        tokio::select! {
            request = read_client_frame(&mut reader) => {
                let request = match request {
                    Ok(request) => request,
                    Err(e) if matches!(e.kind(), std::io::ErrorKind::UnexpectedEof) => {
                        info!("client disconnected from pty");
                        break;
                    }
                    Err(e) => {
                        error!(%e, "failed to read client pty frame");
                        let _ = attachment.control_tx.send(ClientControl::Detach).await;
                        break;
                    }
                };

                let detach = matches!(request, RequestFrame::Detach);
                let result = match request {
                    RequestFrame::Input(bytes) => attachment.client_tx.send(bytes).await.map_err(|_| ()),
                    RequestFrame::Resize(term_size) => attachment.control_tx.send(ClientControl::Resize(term_size)).await.map_err(|_| ()),
                    RequestFrame::Detach => attachment.control_tx.send(ClientControl::Detach).await.map_err(|_| ()),
                };

                if result.is_err() || detach {
                    break;
                }
            }
            frame = attachment.server_rx.recv() => {
                let Some(frame) = frame else {
                    break;
                };
                let response = match frame {
                    ServerFrame::Output(bytes) => ResponseFrame::Output(bytes),
                    ServerFrame::Closed => ResponseFrame::Closed,
                    ServerFrame::Error(bytes) => ResponseFrame::Error(String::from_utf8_lossy(&bytes).into_owned()),
                };
                let detach = matches!(response, ResponseFrame::Closed | ResponseFrame::Error(_));
                let bytes = match bytes::Bytes::try_from(response) {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        error!(%e, "failed to encode server pty frame");
                        break;
                    }
                };
                if let Err(e) = writer.write_all(&bytes).await {
                    error!(%e, "failed to write server pty frame");
                    break;
                }
                if detach {
                    break;
                }
            }
        }
    }
}
