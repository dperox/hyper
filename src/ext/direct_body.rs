//! Fixed-length transfers on the application's plaintext HTTP/1 connection.

use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

/// An HTTP/1 server response whose body is written directly to the connection.
///
/// Set a matching Content-Length and attach this extension only to a response
/// on the exact plaintext socket used by the transfer. The future must perform
/// no writes until polled and write at most `length` bytes. It must report the
/// number written and must stop writing when dropped. Hyper flushes pending
/// headers before polling it and closes the connection on error or short count.
///
/// The transfer replaces the response body on HTTP/1. Other protocols ignore
/// this extension. A transfer can be consumed only once, even across clones.
#[derive(Clone)]
pub struct Http1DirectBody(Arc<Mutex<Option<Box<DirectTransfer>>>>);

pub(crate) struct DirectTransfer {
    pub(crate) length: u64,
    pub(crate) headers_flushed: bool,
    pub(crate) future: Pin<Box<dyn Future<Output = io::Result<u64>> + Send>>,
}

impl Http1DirectBody {
    /// Constructs a one-shot direct transfer of a known number of bytes.
    pub fn new(
        length: u64,
        transfer: impl Future<Output = io::Result<u64>> + Send + 'static,
    ) -> Self {
        Self(Arc::new(Mutex::new(Some(Box::new(DirectTransfer {
            length,
            headers_flushed: false,
            future: Box::pin(transfer),
        })))))
    }

    pub(crate) fn take(self) -> Option<Box<DirectTransfer>> {
        self.0.lock().unwrap().take()
    }
}

impl fmt::Debug for Http1DirectBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Http1DirectBody").finish_non_exhaustive()
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::common::io::Compat;
    use bytes::Bytes;
    use http_body_util::Full;
    use std::convert::Infallible;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixStream;
    use tokio::sync::{Mutex, Semaphore};

    #[tokio::test]
    async fn direct_body_flushes_before_transfer_and_orders_next_response() {
        check_pipeline(4).await;
    }

    #[tokio::test]
    async fn direct_body_short_write_closes_before_next_response() {
        check_pipeline(2).await;
    }

    async fn check_pipeline(written: usize) {
        let (server, client) = std::os::unix::net::UnixStream::pair().unwrap();
        server.set_nonblocking(true).unwrap();
        client.set_nonblocking(true).unwrap();
        let writer = Arc::new(Mutex::new(
            UnixStream::from_std(server.try_clone().unwrap()).unwrap(),
        ));
        let server = Compat::new(UnixStream::from_std(server).unwrap());
        let mut client = UnixStream::from_std(client).unwrap();
        let permit = Arc::new(Semaphore::new(0));
        let wait = permit.clone();
        let service =
            crate::service::service_fn(move |req: crate::Request<crate::body::Incoming>| {
                let mut response = if req.uri().path() == "/file" {
                    let writer = writer.clone();
                    let wait = wait.clone();
                    let transfer = Http1DirectBody::new(4, async move {
                        let _permit = wait.acquire().await.unwrap();
                        writer.lock().await.write_all(&b"file"[..written]).await?;
                        Ok(written as u64)
                    });
                    let mut response = http::Response::new(Full::new(Bytes::new()));
                    response
                        .headers_mut()
                        .insert(http::header::CONTENT_LENGTH, "4".parse().unwrap());
                    response.extensions_mut().insert(transfer);
                    response
                } else {
                    http::Response::new(Full::new(Bytes::from_static(b"next")))
                };
                response
                    .headers_mut()
                    .insert("server", "test".parse().unwrap());
                std::future::ready(Ok::<_, Infallible>(response))
            });
        let server = tokio::spawn(
            crate::server::conn::http1::Builder::new()
                .auto_date_header(false)
                .pipeline_flush(true)
                .serve_connection(server, service),
        );
        // Buffer a second request so that a normal pipelined flush could be deferred.
        client.write_all(b"GET /file HTTP/1.1\r\nhost: test\r\n\r\nGET /next HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n").await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(client.read_u8().await.unwrap());
            }
            assert!(head.starts_with(b"HTTP/1.1 200 OK\r\n"));
            assert!(std::str::from_utf8(&head)
                .unwrap()
                .contains("content-length: 4\r\n"));
            permit.add_permits(1);
            let mut rest = Vec::new();
            client.read_to_end(&mut rest).await.unwrap();
            let result = server.await.unwrap();
            if written == 4 {
                assert!(rest.starts_with(b"fileHTTP/1.1 200 OK\r\n"));
                assert!(rest.ends_with(b"\r\n\r\nnext"));
                result.unwrap();
            } else {
                assert_eq!(rest, b"fi");
                assert!(result.unwrap_err().is_body_write_aborted());
            }
        })
        .await
        .expect("pipeline must make progress");
    }
}
