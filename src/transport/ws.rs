use super::AcceptStopHandle;
use crate::async_rt;
use crate::codec::FramedIo;
use crate::endpoint::{Endpoint, Host, Port};
use crate::task_handle::TaskHandle;
use crate::ZmqResult;

use futures::{select, FutureExt, Sink, Stream};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{accept_async, connect_async, tungstenite::protocol::Message, WebSocketStream, MaybeTlsStream};
use std::pin::Pin;
use std::task::{Context, Poll};

/// Enum that handles both WebSocket stream types
enum WsStreamType {
    Plain(WebSocketStream<TcpStream>),
    MaybeTls(WebSocketStream<MaybeTlsStream<TcpStream>>),
}

impl Stream for WsStreamType {
    type Item = Result<Message, tokio_tungstenite::tungstenite::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match &mut *self {
            WsStreamType::Plain(ws) => Pin::new(ws).poll_next(cx),
            WsStreamType::MaybeTls(ws) => Pin::new(ws).poll_next(cx),
        }
    }
}

impl Sink<Message> for WsStreamType {
    type Error = tokio_tungstenite::tungstenite::Error;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match &mut *self {
            WsStreamType::Plain(ws) => Pin::new(ws).poll_ready(cx),
            WsStreamType::MaybeTls(ws) => Pin::new(ws).poll_ready(cx),
        }
    }

    fn start_send(mut self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
        match &mut *self {
            WsStreamType::Plain(ws) => Pin::new(ws).start_send(item),
            WsStreamType::MaybeTls(ws) => Pin::new(ws).start_send(item),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match &mut *self {
            WsStreamType::Plain(ws) => Pin::new(ws).poll_flush(cx),
            WsStreamType::MaybeTls(ws) => Pin::new(ws).poll_flush(cx),
        }
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match &mut *self {
            WsStreamType::Plain(ws) => Pin::new(ws).poll_close(cx),
            WsStreamType::MaybeTls(ws) => Pin::new(ws).poll_close(cx),
        }
    }
}

/// Helper struct to wrap WebSocket for use with ZMQ codec
/// This stores buffered data from WebSocket messages
struct WebSocketAdapter {
    ws: WsStreamType,
    read_buffer: Vec<u8>,
    read_pos: usize,
}

impl WebSocketAdapter {
    fn from_plain(ws: WebSocketStream<TcpStream>) -> Self {
        Self { 
            ws: WsStreamType::Plain(ws),
            read_buffer: Vec::new(),
            read_pos: 0,
        }
    }
    
    fn from_maybe_tls(ws: WebSocketStream<MaybeTlsStream<TcpStream>>) -> Self {
        Self { 
            ws: WsStreamType::MaybeTls(ws),
            read_buffer: Vec::new(),
            read_pos: 0,
        }
    }
}

// Implement AsyncRead for WebSocketAdapter
impl tokio::io::AsyncRead for WebSocketAdapter {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        // If we have buffered data, return it first
        if self.read_pos < self.read_buffer.len() {
            let remaining_in_buffer = self.read_buffer.len() - self.read_pos;
            let to_copy = std::cmp::min(remaining_in_buffer, buf.remaining());
            buf.put_slice(&self.read_buffer[self.read_pos..self.read_pos + to_copy]);
            self.read_pos += to_copy;
            
            // If buffer is fully consumed, clear it
            if self.read_pos >= self.read_buffer.len() {
                self.read_buffer.clear();
                self.read_pos = 0;
            }
            
            return Poll::Ready(Ok(()));
        }
        
        // Otherwise, read a new message from WebSocket
        match Pin::new(&mut self.ws).poll_next(cx) {
            Poll::Ready(Some(Ok(Message::Binary(data)))) => {
                let to_copy = std::cmp::min(data.len(), buf.remaining());
                buf.put_slice(&data[..to_copy]);
                
                // If there's leftover data, buffer it
                if to_copy < data.len() {
                    self.read_buffer = data[to_copy..].to_vec();
                    self.read_pos = 0;
                }
                
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Some(Ok(Message::Close(_)))) | Poll::Ready(None) => {
                Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionAborted,
                    "WebSocket closed",
                )))
            }
            Poll::Ready(Some(Ok(_))) => {
                // For non-binary messages, wake and try again
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Poll::Ready(Some(Err(e))) => {
                Poll::Ready(Err(std::io::Error::new(std::io::ErrorKind::Other, e)))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

// Implement AsyncWrite for WebSocketAdapter
impl tokio::io::AsyncWrite for WebSocketAdapter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, std::io::Error>> {
        // Check if sink is ready
        match Pin::new(&mut self.ws).poll_ready(cx) {
            Poll::Ready(Ok(())) => {
                let msg = Message::Binary(buf.to_vec());
                match Pin::new(&mut self.ws).start_send(msg) {
                    Ok(()) => Poll::Ready(Ok(buf.len())),
                    Err(e) => Poll::Ready(Err(std::io::Error::new(std::io::ErrorKind::Other, e))),
                }
            }
            Poll::Ready(Err(e)) => {
                Poll::Ready(Err(std::io::Error::new(std::io::ErrorKind::Other, e)))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        Pin::new(&mut self.ws)
            .poll_flush(cx)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        Pin::new(&mut self.ws)
            .poll_close(cx)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
    }
}

fn make_framed_ws(stream: WebSocketAdapter) -> FramedIo {
    use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
    let (read, write) = tokio::io::split(stream);
    FramedIo::new(Box::new(read.compat()), Box::new(write.compat_write()))
}

pub(crate) async fn connect(host: &Host, port: Port) -> ZmqResult<(FramedIo, Endpoint)> {
    let url = format!("ws://{}:{}", host, port);
    let (ws_stream, _) = connect_async(&url).await
        .map_err(|_| crate::ZmqError::Socket("Failed to connect to WebSocket"))?;
    
    let peer_endpoint = Endpoint::Ws(host.clone(), port);
    let adapter = WebSocketAdapter::from_maybe_tls(ws_stream);
    Ok((make_framed_ws(adapter), peer_endpoint))
}

pub(crate) async fn begin_accept<T>(
    mut host: Host,
    port: Port,
    cback: impl Fn(ZmqResult<(FramedIo, Endpoint)>) -> T + Send + 'static,
) -> ZmqResult<(Endpoint, AcceptStopHandle)>
where
    T: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind((host.to_string().as_str(), port)).await?;
    let resolved_addr = listener.local_addr()?;
    let (stop_channel, stop_callback) = futures::channel::oneshot::channel::<()>();
    let task_handle = async_rt::task::spawn(async move {
        let mut stop_callback = stop_callback.fuse();
        loop {
            select! {
                incoming = listener.accept().fuse() => {
                    let maybe_accepted = match incoming {
                        Ok((tcp_stream, remote_addr)) => {
                            match accept_async(tcp_stream).await {
                                Ok(ws_stream) => {
                                    let remote_endpoint = Endpoint::Ws(remote_addr.ip().into(), remote_addr.port());
                                    let adapter = WebSocketAdapter::from_plain(ws_stream);
                                    Ok((make_framed_ws(adapter), remote_endpoint))
                                }
                                Err(_) => Err(crate::ZmqError::Socket("Failed to accept WebSocket connection"))
                            }
                        }
                        Err(e) => Err(e.into())
                    };
                    async_rt::task::spawn(cback(maybe_accepted));
                }
                _ = stop_callback => {
                    break
                }
            }
        }
        Ok(())
    });
    
    debug_assert_ne!(resolved_addr.port(), 0);
    let port = resolved_addr.port();
    let resolved_host: Host = resolved_addr.ip().into();
    if let Host::Ipv4(ip) = host {
        debug_assert_eq!(ip, resolved_addr.ip());
        host = resolved_host;
    } else if let Host::Ipv6(ip) = host {
        debug_assert_eq!(ip, resolved_addr.ip());
        host = resolved_host;
    }
    Ok((
        Endpoint::Ws(host, port),
        AcceptStopHandle(TaskHandle::new(stop_channel, task_handle)),
    ))
}
