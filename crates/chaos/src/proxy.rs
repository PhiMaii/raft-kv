//! A TCP proxy for one direction of one link between two nodes.
//!
//! Every node reaches every other node through a proxy of its own, so the
//! harness can cut a single direction of a single link, which is how it
//! builds asymmetric partitions. A cut link either drops its connections
//! (the sender sees resets and reconnects) or stalls them (the connections
//! stay open, no bytes move, and whatever was in flight arrives late once
//! the link heals, as after a black-hole partition).

use std::io;
use std::net::SocketAddr;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// How a cut link behaves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CutMode {
    /// Close every connection and refuse new ones.
    Drop,
    /// Keep connections open but move no bytes until the link heals.
    Stall,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct State {
    cut: Option<CutMode>,
    /// Increases whenever the link is cut in drop mode; connections from an
    /// earlier generation close.
    generation: u64,
}

/// One direction of one link.
#[derive(Debug)]
pub struct Proxy {
    address: SocketAddr,
    state: watch::Sender<State>,
    task: JoinHandle<()>,
}

impl Proxy {
    /// Starts a proxy on a free local port that forwards to `target`.
    pub async fn start(target: SocketAddr) -> io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let (state, watcher) = watch::channel(State {
            cut: None,
            generation: 0,
        });
        let task = tokio::spawn(accept_loop(listener, target, watcher));
        Ok(Self {
            address,
            state,
            task,
        })
    }

    /// Where the proxy listens.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Cuts the link.
    pub fn cut(&self, mode: CutMode) {
        self.state.send_modify(|state| {
            state.cut = Some(mode);
            if mode == CutMode::Drop {
                state.generation += 1;
            }
        });
    }

    /// Lets traffic through again.
    pub fn heal(&self) {
        self.state.send_modify(|state| state.cut = None);
    }

    /// Whether the link is cut.
    pub fn is_cut(&self) -> bool {
        self.state.borrow().cut.is_some()
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn accept_loop(listener: TcpListener, target: SocketAddr, state: watch::Receiver<State>) {
    let mut connections = tokio::task::JoinSet::new();
    loop {
        let Ok((inbound, _)) = listener.accept().await else {
            continue;
        };
        let current = *state.borrow();
        if current.cut == Some(CutMode::Drop) {
            continue; // dropping `inbound` closes it
        }
        // Reap finished connections now and then.
        while connections.try_join_next().is_some() {}
        connections.spawn(forward(inbound, target, state.clone(), current.generation));
    }
}

/// Forwards one connection in both directions until either side closes or
/// the link is cut in drop mode.
async fn forward(
    inbound: TcpStream,
    target: SocketAddr,
    state: watch::Receiver<State>,
    generation: u64,
) {
    let Ok(outbound) = TcpStream::connect(target).await else {
        return;
    };
    let _ = inbound.set_nodelay(true);
    let _ = outbound.set_nodelay(true);
    let (in_read, in_write) = inbound.into_split();
    let (out_read, out_write) = outbound.into_split();
    let mut watcher = state.clone();
    let dropped = async move {
        // Ends when the link is cut in drop mode after this connection opened.
        let _ = watcher.wait_for(|s| s.generation != generation).await;
    };
    tokio::select! {
        _ = pump(in_read, out_write, state.clone()) => {}
        _ = pump(out_read, in_write, state.clone()) => {}
        () = dropped => {}
    }
}

/// Copies bytes from `from` to `to`, holding them while the link stalls.
async fn pump(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut state: watch::Receiver<State>,
) -> io::Result<()> {
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let n = from.read(&mut buffer).await?;
        if n == 0 {
            return Ok(());
        }
        // A stalled link delivers nothing until it heals.
        let _ = state.wait_for(|s| s.cut != Some(CutMode::Stall)).await;
        to.write_all(&buffer[..n]).await?;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// An echo server, and a proxy in front of it.
    async fn setup() -> Proxy {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = server.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = server.accept().await.unwrap();
                tokio::spawn(async move {
                    let (mut read, mut write) = socket.split();
                    let _ = tokio::io::copy(&mut read, &mut write).await;
                });
            }
        });
        Proxy::start(target).await.unwrap()
    }

    async fn echo(stream: &mut TcpStream, byte: u8) -> io::Result<u8> {
        stream.write_all(&[byte]).await?;
        let mut answer = [0];
        stream.read_exact(&mut answer).await?;
        Ok(answer[0])
    }

    #[tokio::test]
    async fn forwards_until_cut_and_again_after_healing() {
        let proxy = setup().await;
        let mut stream = TcpStream::connect(proxy.address()).await.unwrap();
        assert_eq!(echo(&mut stream, 7).await.unwrap(), 7);

        proxy.cut(CutMode::Drop);
        // The open connection is closed...
        let closed = tokio::time::timeout(Duration::from_secs(2), echo(&mut stream, 8)).await;
        assert!(matches!(closed, Ok(Err(_))), "{closed:?}");
        // ...and new ones are refused.
        let mut fresh = TcpStream::connect(proxy.address()).await.unwrap();
        assert!(echo(&mut fresh, 9).await.is_err());

        proxy.heal();
        let mut healed = TcpStream::connect(proxy.address()).await.unwrap();
        assert_eq!(echo(&mut healed, 10).await.unwrap(), 10);
    }

    #[tokio::test]
    async fn a_stalled_link_delivers_late() {
        let proxy = setup().await;
        let mut stream = TcpStream::connect(proxy.address()).await.unwrap();
        assert_eq!(echo(&mut stream, 1).await.unwrap(), 1);

        proxy.cut(CutMode::Stall);
        stream.write_all(&[2]).await.unwrap();
        let mut answer = [0];
        let held =
            tokio::time::timeout(Duration::from_millis(300), stream.read_exact(&mut answer)).await;
        assert!(held.is_err(), "nothing arrives while the link stalls");

        proxy.heal();
        tokio::time::timeout(Duration::from_secs(2), stream.read_exact(&mut answer))
            .await
            .expect("delivered after healing")
            .unwrap();
        assert_eq!(answer[0], 2);
    }
}
