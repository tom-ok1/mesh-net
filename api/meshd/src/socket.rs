use std::fmt;
use std::io;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};

use api_grpc::mesh::admin::v1::admin_server::AdminServer;
use api_grpc::mesh::v1::mesh_server::MeshServer;
use coordination_node::CoordinationHandle;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;

use crate::tap::Tap;
use crate::{AdminService, MeshService};

const GROUP_MODE: u32 = 0o660;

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

    pub fn give_to(&self, group: &Group) -> io::Result<()> {
        std::os::unix::fs::chown(self.path(), None, Some(group.gid))?;
        let given = std::fs::metadata(self.path())?.gid();
        if given != group.gid {
            return Err(io::Error::other(format!(
                "chown left the socket's group {given}, not {}",
                group.gid
            )));
        }
        std::fs::set_permissions(self.path(), std::fs::Permissions::from_mode(GROUP_MODE))
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.file.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Group {
    said: String,
    gid: u32,
}

impl Group {
    pub fn find(said: &str) -> io::Result<Self> {
        let (found, missing) = match said.parse() {
            Ok(gid) => (
                nix::unistd::Group::from_gid(nix::unistd::Gid::from_raw(gid)),
                "no group has that number",
            ),
            Err(_) => (
                nix::unistd::Group::from_name(said),
                "no group has that name",
            ),
        };
        let found = found
            .map_err(io::Error::from)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, missing))?;
        if found.gid.as_raw() == u32::MAX {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "its number, 4294967295, tells chown to leave the group as it is",
            ));
        }
        Ok(Self {
            said: said.to_owned(),
            gid: found.gid.as_raw(),
        })
    }
}

impl fmt::Display for Group {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.said)
    }
}

#[derive(Debug)]
pub struct Sockets {
    pub mesh: Socket,
    pub admin: Socket,
}

pub async fn serve(
    node: CoordinationHandle,
    log: Tap,
    sockets: Sockets,
) -> Result<(), tonic::transport::Error> {
    let Sockets {
        mesh: Socket {
            listener: mesh_listener,
            file: mesh_file,
        },
        admin:
            Socket {
                listener: admin_listener,
                file: admin_file,
            },
    } = sockets;
    let mesh = Server::builder()
        .add_service(MeshServer::new(MeshService::new(node.clone())))
        .serve_with_incoming(UnixListenerStream::new(mesh_listener));
    let admin = Server::builder()
        .add_service(AdminServer::new(AdminService::new(node, log)))
        .serve_with_incoming(UnixListenerStream::new(admin_listener));
    let served = tokio::select! {
        served = mesh => served,
        served = admin => served,
    };
    drop((mesh_file, admin_file));
    served
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_group_chown_leaves_unchanged_is_refused_and_the_socket_keeps_its_mode() {
        let dir = std::env::temp_dir().join(format!("meshd-socket-{}", std::process::id()));
        drop(std::fs::remove_dir_all(&dir));
        std::fs::create_dir_all(&dir).unwrap();
        let socket = Socket::bind(dir.join("m.sock")).unwrap();
        let before = std::fs::metadata(socket.path()).unwrap();

        let unchanged = Group {
            said: "4294967295".to_owned(),
            gid: u32::MAX,
        };

        assert!(socket.give_to(&unchanged).is_err());

        let after = std::fs::metadata(socket.path()).unwrap();
        assert_eq!(after.gid(), before.gid());
        assert_eq!(after.mode(), before.mode());
        drop(socket);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
