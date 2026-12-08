use std::fmt;
use std::io;
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};

use api_grpc::mesh::admin::v1::admin_server::AdminServer;
use api_grpc::mesh::v1::mesh_server::MeshServer;
use coordination_node::CoordinationHandle;
use socket2::{Domain, SockAddr, Type};
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;

use crate::tap::Tap;
use crate::{AdminService, MeshService};

const GROUP_MODE: u32 = 0o660;
const OWNER_MODE: u32 = 0o600;
const BACKLOG: i32 = 1024;

#[derive(Debug, Clone, Copy)]
pub enum Access<'a> {
    Umask,
    Owner,
    Group(&'a Group),
}

#[derive(Debug)]
pub enum Refused {
    Bind(io::Error),
    Give(io::Error),
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bind(e) | Self::Give(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for Refused {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Bind(e) | Self::Give(e) => Some(e),
        }
    }
}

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
    pub fn bind(path: impl Into<PathBuf>, access: Access<'_>) -> Result<Self, Refused> {
        let unready = Unready::bind(path.into()).map_err(Refused::Bind)?;
        unready.give(access).map_err(Refused::Give)?;
        unready.listen().map_err(Refused::Bind)
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.file.0
    }
}

#[derive(Debug)]
struct Unready {
    socket: socket2::Socket,
    file: SocketFile,
    made: (u64, u64),
}

impl Unready {
    fn bind(path: PathBuf) -> io::Result<Self> {
        if std::fs::symlink_metadata(&path).is_ok() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "something is already at that path",
            ));
        }
        let socket = socket2::Socket::new(Domain::UNIX, Type::STREAM, None)?;
        socket.bind(&SockAddr::unix(&path)?)?;
        let file = SocketFile(path);
        let bound = std::fs::symlink_metadata(&file.0)?;
        if !bound.file_type().is_socket() {
            return Err(io::Error::other(
                "the file at the path is not the socket bound",
            ));
        }
        let mode = bound.mode() & 0o777;
        if mode & 0o002 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "the socket has mode {mode:04o}, so every local user may connect and use the node: \
                     run meshd under a umask that withholds write from others, such as 007 or 077"
                ),
            ));
        }
        Ok(Self {
            socket,
            file,
            made: (bound.dev(), bound.ino()),
        })
    }

    fn give(&self, access: Access<'_>) -> io::Result<()> {
        match access {
            Access::Umask => Ok(()),
            Access::Owner => self.set_mode(OWNER_MODE),
            Access::Group(group) => {
                self.still_bound()?;
                std::os::unix::fs::lchown(&self.file.0, None, Some(group.gid))?;
                let given = self.still_bound()?.gid();
                if given != group.gid {
                    return Err(io::Error::other(format!(
                        "chown left the socket's group {given}, not {}",
                        group.gid
                    )));
                }
                self.set_mode(GROUP_MODE)
            }
        }
    }

    fn set_mode(&self, mode: u32) -> io::Result<()> {
        self.still_bound()?;
        std::fs::set_permissions(&self.file.0, std::fs::Permissions::from_mode(mode))?;
        let set = self.still_bound()?.mode() & 0o777;
        if set != mode {
            return Err(io::Error::other(format!(
                "the socket has mode {set:04o}, not {mode:04o}"
            )));
        }
        Ok(())
    }

    fn still_bound(&self) -> io::Result<std::fs::Metadata> {
        let now = std::fs::symlink_metadata(&self.file.0)?;
        if (now.dev(), now.ino()) != self.made {
            return Err(io::Error::other(
                "the file at the path is no longer the socket meshd bound",
            ));
        }
        Ok(now)
    }

    fn listen(self) -> io::Result<Socket> {
        self.socket.listen(BACKLOG)?;
        self.socket.set_nonblocking(true)?;
        let listener = std::os::unix::net::UnixListener::from(self.socket);
        Ok(Socket {
            listener: UnixListener::from_std(listener)?,
            file: self.file,
        })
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

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("meshd-socket-{name}-{}", std::process::id()));
        drop(std::fs::remove_dir_all(&dir));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn a_group_chown_leaves_unchanged_is_refused_and_the_socket_keeps_its_mode() {
        let dir = scratch("unchanged");
        let unready = Unready::bind(dir.join("m.sock")).unwrap();
        let before = std::fs::metadata(&unready.file.0).unwrap();

        let unchanged = Group {
            said: "4294967295".to_owned(),
            gid: u32::MAX,
        };

        assert!(unready.give(Access::Group(&unchanged)).is_err());

        let after = std::fs::metadata(&unready.file.0).unwrap();
        assert_eq!(after.gid(), before.gid());
        assert_eq!(after.mode(), before.mode());
        drop(unready);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_peer_that_connects_before_the_socket_is_given_is_refused() {
        let dir = scratch("early");
        let path = dir.join("m.sock");
        let unready = Unready::bind(path.clone()).unwrap();

        let early = std::os::unix::net::UnixStream::connect(&path);
        assert_eq!(
            early.map_err(|e| e.kind()).err(),
            Some(io::ErrorKind::ConnectionRefused)
        );

        unready.give(Access::Owner).unwrap();
        let socket = unready.listen().unwrap();
        std::os::unix::net::UnixStream::connect(&path).unwrap();
        drop(socket);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_file_swapped_in_for_the_socket_is_given_to_no_one() {
        let dir = scratch("swapped");
        let path = dir.join("m.sock");
        let other = dir.join("seed");
        std::fs::write(&other, "").unwrap();
        std::fs::set_permissions(&other, std::fs::Permissions::from_mode(0o600)).unwrap();
        let before = std::fs::metadata(&other).unwrap();
        let mine = Group {
            said: "mine".to_owned(),
            gid: nix::unistd::getegid().as_raw(),
        };

        for swap in ["symlink", "rename"] {
            let unready = Unready::bind(path.clone()).unwrap();
            std::fs::remove_file(&path).unwrap();
            match swap {
                "symlink" => std::os::unix::fs::symlink(&other, &path).unwrap(),
                _ => std::fs::hard_link(&other, &path).unwrap(),
            }
            for access in [Access::Owner, Access::Group(&mine)] {
                assert!(unready.give(access).is_err(), "{swap} {access:?}");
            }
            let after = std::fs::metadata(&other).unwrap();
            assert_eq!(after.mode(), before.mode(), "{swap}");
            assert_eq!(after.gid(), before.gid(), "{swap}");
            drop(unready);
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_symlink_at_the_path_is_refused_and_nothing_is_made_where_it_leads() {
        let dir = scratch("symlink");
        let path = dir.join("m.sock");
        std::os::unix::fs::symlink(dir.join("there.sock"), &path).unwrap();

        let refused = Socket::bind(path.clone(), Access::Umask).unwrap_err();

        assert!(
            matches!(&refused, Refused::Bind(e) if e.kind() == io::ErrorKind::AlreadyExists),
            "{refused:?}"
        );
        assert!(!dir.join("there.sock").exists());
        assert!(
            std::fs::symlink_metadata(&path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
