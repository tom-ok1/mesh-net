use std::io;
use std::os::unix::fs::PermissionsExt as _;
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
        let file = SocketFile(path);
        let mode = std::fs::metadata(&file.0)?.permissions().mode() & 0o777;
        if mode & 0o002 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "the socket has mode {mode:04o}, so every local user may connect and use the node: \
                     run meshd under a umask that withholds write from others, such as 007 or 077"
                ),
            ));
        }
        Ok(Self { listener, file })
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
) -> Result<(), tonic::transport::Error> {
    let Socket { listener, file } = socket;
    let served = Server::builder()
        .add_service(MeshServer::new(MeshService::new(node, log)))
        .serve_with_incoming(UnixListenerStream::new(listener))
        .await;
    drop(file);
    served
}
