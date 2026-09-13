use std::{
    future::Future,
    io,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Request, StatusCode, Uri};
use hyper_util::{
    client::legacy::Client as HttpClient,
    rt::{TokioExecutor, TokioIo},
};
use thiserror::Error;
use tokio::net::UnixStream;
use tower_service::Service as TowerService;

use crate::api::service::{Service, ServiceName, ServiceStatus};

#[derive(Clone, Debug)]
pub struct Client {
    inner: HttpClient<UnixConnector, Full<Bytes>>,
}

impl Client {
    /// Opens the Unix socket now; HTTP setup happens on the first request.
    pub async fn new(path: impl AsRef<Path>) -> Result<Self, Error> {
        let path = path.as_ref().to_path_buf();
        let stream = UnixStream::connect(&path).await?;
        let connector = UnixConnector {
            path,
            initial: Arc::new(Mutex::new(Some(stream))),
        };
        let inner = HttpClient::builder(TokioExecutor::new()).build(connector);

        Ok(Self { inner })
    }

    /// Creates and starts a service.
    pub async fn create_service(&self, service: &Service) -> Result<ServiceStatus, Error> {
        let request = Request::post("http://localhost/service/start")
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .body(Full::new(Bytes::from(serde_json::to_vec(service)?)))?;
        let response = self.inner.request(request).await?;
        let status = response.status();
        let body = response.into_body().collect().await?.to_bytes();
        if !status.is_success() {
            return Err(Error::Api {
                status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        Ok(serde_json::from_slice(&body)?)
    }

    /// Gets a service's status
    pub async fn get_service(&self, name: ServiceName) -> Result<ServiceStatus, Error> {
        let request = Request::get(format!("http://localhost/service/{name}/status"))
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .body(Full::new(Bytes::default()))?;
        let response = self.inner.request(request).await?;
        let status = response.status();
        let body = response.into_body().collect().await?.to_bytes();
        if !status.is_success() {
            return Err(Error::Api {
                status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        Ok(serde_json::from_slice(&body)?)
    }

    /// Stop a service
    pub async fn stop_service(&self, name: ServiceName) -> Result<ServiceStatus, Error> {
        let request = Request::post(format!("http://localhost/service/{name}/stop"))
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .body(Full::new(Bytes::default()))?;
        let response = self.inner.request(request).await?;
        let status = response.status();
        let body = response.into_body().collect().await?.to_bytes();
        if !status.is_success() {
            return Err(Error::Api {
                status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        Ok(serde_json::from_slice(&body)?)
    }
}

#[derive(Clone, Debug)]
struct UnixConnector {
    path: PathBuf,
    initial: Arc<Mutex<Option<UnixStream>>>,
}

impl TowerService<Uri> for UnixConnector {
    type Response = TokioIo<UnixStream>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: Uri) -> Self::Future {
        let initial = self.initial.lock().unwrap().take();
        let path = self.path.clone();
        Box::pin(async move {
            let stream = match initial {
                Some(stream) => stream,
                None => UnixStream::connect(path).await?,
            };
            Ok(TokioIo::new(stream))
        })
    }
}

#[derive(Error, Debug)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Hyper(#[from] hyper::Error),

    #[error(transparent)]
    Client(#[from] hyper_util::client::legacy::Error),

    #[error(transparent)]
    Http(#[from] hyper::http::Error),

    #[error("server returned {status}: {body}")]
    Api { status: StatusCode, body: String },
}
