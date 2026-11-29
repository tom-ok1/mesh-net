//! The Unix domain socket meshd serves on (docs/adr/0027): whoever may open the
//! file may use the node.

use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};

use api_grpc::mesh::v1::mesh_server::MeshServer;
use coordination_node::CoordinationHandle;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;

use crate::MeshService;

/// A Unix domain socket bound for meshd. Binding fails if the path exists; the file
/// is removed when the socket, or the [`serve`] that took it, is dropped.
#[derive(Debug)]
pub struct Socket {
    listener: UnixListener,
    file: SocketFile,
}

#[derive(Debug)]
struct SocketFile(PathBuf);

impl Drop for SocketFile {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.0));
    }
}

impl Socket {
    /// Binds a socket at `path`, with the permissions the process's umask gives
    /// it. Must be called inside a tokio runtime.
    ///
    /// # Errors
    ///
    /// The error of the bind: among others, the path exists.
    pub fn bind(path: impl Into<PathBuf>) -> io::Result<Self> {
        let path = path.into();
        let listener = UnixListener::bind(&path)?;
        Ok(Self {
            listener,
            file: SocketFile(path),
        })
    }

    /// The socket's path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.file.0
    }
}

/// Serves the service over `node` on `socket` until `shutdown` resolves, then stops
/// taking connections and returns once the calls in progress have ended. The
/// socket's file is removed when it returns or is dropped.
///
/// # Errors
///
/// The transport's error.
pub async fn serve(
    node: CoordinationHandle,
    socket: Socket,
    shutdown: impl Future<Output = ()>,
) -> Result<(), tonic::transport::Error> {
    let Socket { listener, file } = socket;
    let served = Server::builder()
        .add_service(MeshServer::new(MeshService::new(node)))
        .serve_with_incoming_shutdown(UnixListenerStream::new(listener), shutdown)
        .await;
    drop(file);
    served
}
