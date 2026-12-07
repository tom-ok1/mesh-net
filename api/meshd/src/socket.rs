use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};

use api_grpc::mesh::v1::mesh_server::MeshServer;
use coordination_node::CoordinationHandle;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;

use crate::MeshService;
use crate::tap::Tap;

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
    pub fn bind(path: impl Into<PathBuf>) -> io::Result<Self> {
        let path = path.into();
        let listener = UnixListener::bind(&path)?;
        Ok(Self {
            listener,
            file: SocketFile(path),
        })
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.file.0
    }
}

pub async fn serve(
    node: CoordinationHandle,
    log: Tap,
    socket: Socket,
    shutdown: impl Future<Output = ()>,
) -> Result<(), tonic::transport::Error> {
    let Socket { listener, file } = socket;
    let served = Server::builder()
        .add_service(MeshServer::new(MeshService::new(node, log)))
        .serve_with_incoming_shutdown(UnixListenerStream::new(listener), shutdown)
        .await;
    drop(file);
    served
}
