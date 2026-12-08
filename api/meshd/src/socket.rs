use std::fmt;
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};

use api_grpc::mesh::admin::v1::admin_server::AdminServer;
use api_grpc::mesh::v1::mesh_server::MeshServer;
use coordination_node::CoordinationHandle;
use nix::fcntl::{AT_FDCWD, AtFlags, OFlag, open};
use nix::sys::stat::{FchmodatFlags, FileStat, Mode, SFlag, fchmod, fchmodat, fstat, fstatat};
use nix::unistd::{Gid, UnlinkatFlags, fchownat, geteuid, linkat, unlinkat};
use socket2::{Domain, SockAddr, Type};
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;

use crate::tap::Tap;
use crate::{AdminService, MeshService};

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
    private: PrivateDir,
    path: PathBuf,
}

#[derive(Debug)]
struct PrivateDir {
    path: PathBuf,
    fd: OwnedFd,
}

impl PrivateDir {
    const SOCKET: &'static str = "s";

    fn beside(path: &Path) -> io::Result<Self> {
        let parent = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        let mut taken = None;
        for attempt in 0..16 {
            let dir = parent.join(format!(".m{attempt:x}"));
            match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => return Self::hold(dir),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => taken = Some(e),
                Err(e) => return Err(e),
            }
        }
        Err(taken.unwrap_or_else(|| io::Error::from(io::ErrorKind::AlreadyExists)))
    }

    fn hold(path: PathBuf) -> io::Result<Self> {
        let opened = open(
            &path,
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::empty(),
        );
        let fd = match opened {
            Ok(fd) => fd,
            Err(e) => {
                drop(std::fs::remove_dir(&path));
                return Err(e.into());
            }
        };
        let held = Self { path, fd };
        if fstat(&held.fd)?.st_uid != geteuid().as_raw() {
            return Err(io::Error::other(
                "the directory meshd made to bind in is not meshd's",
            ));
        }
        fchmod(&held.fd, Mode::S_IRWXU)?;
        Ok(held)
    }

    fn socket(&self) -> PathBuf {
        self.path.join(Self::SOCKET)
    }

    fn stat(&self) -> io::Result<FileStat> {
        Ok(fstatat(
            &self.fd,
            Self::SOCKET,
            AtFlags::AT_SYMLINK_NOFOLLOW,
        )?)
    }
}

impl Drop for PrivateDir {
    fn drop(&mut self) {
        drop(unlinkat(&self.fd, Self::SOCKET, UnlinkatFlags::NoRemoveDir).map_err(io::Error::from));
        drop(std::fs::remove_dir(&self.path));
    }
}

impl Unready {
    fn bind(path: PathBuf) -> io::Result<Self> {
        if std::fs::symlink_metadata(&path).is_ok() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "something is already at that path",
            ));
        }
        let private = PrivateDir::beside(&path)?;
        let socket = socket2::Socket::new(Domain::UNIX, Type::STREAM, None)?;
        let address = SockAddr::unix(private.socket()).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!(
                    "{e}: meshd binds first at {}, in a directory of its own, and only then \
                     links the socket into place; give the socket a name of 5 bytes or more, \
                     or a shorter directory",
                    private.socket().display()
                ),
            )
        })?;
        socket.bind(&address)?;
        let bound = private.stat()?;
        if SFlag::from_bits_truncate(bound.st_mode & SFlag::S_IFMT.bits()) != SFlag::S_IFSOCK {
            return Err(io::Error::other(
                "what meshd bound is not a socket in the directory it made",
            ));
        }
        let mode = u32::from(bound.st_mode) & 0o777;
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
            private,
            path,
        })
    }

    fn give(&self, access: Access<'_>) -> io::Result<()> {
        match access {
            Access::Umask => Ok(()),
            Access::Owner => self.set_mode(Mode::S_IRUSR | Mode::S_IWUSR),
            Access::Group(group) => {
                fchownat(
                    &self.private.fd,
                    PrivateDir::SOCKET,
                    None,
                    Some(Gid::from_raw(group.gid)),
                    AtFlags::AT_SYMLINK_NOFOLLOW,
                )?;
                let given = self.private.stat()?.st_gid;
                if given != group.gid {
                    return Err(io::Error::other(format!(
                        "chown left the socket's group {given}, not {}",
                        group.gid
                    )));
                }
                self.set_mode(Mode::S_IRUSR | Mode::S_IWUSR | Mode::S_IRGRP | Mode::S_IWGRP)
            }
        }
    }

    fn set_mode(&self, mode: Mode) -> io::Result<()> {
        Ok(fchmodat(
            &self.private.fd,
            PrivateDir::SOCKET,
            mode,
            FchmodatFlags::FollowSymlink,
        )?)
    }

    fn listen(self) -> io::Result<Socket> {
        linkat(
            &self.private.fd,
            PrivateDir::SOCKET,
            AT_FDCWD,
            &self.path,
            AtFlags::empty(),
        )?;
        let file = SocketFile(self.path);
        drop(self.private);
        self.socket.listen(BACKLOG)?;
        self.socket.set_nonblocking(true)?;
        let listener = std::os::unix::net::UnixListener::from(self.socket);
        Ok(Socket {
            listener: UnixListener::from_std(listener)?,
            file,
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
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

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
        let before = std::fs::metadata(unready.private.socket()).unwrap();

        let unchanged = Group {
            said: "4294967295".to_owned(),
            gid: u32::MAX,
        };

        assert!(unready.give(Access::Group(&unchanged)).is_err());

        let after = std::fs::metadata(unready.private.socket()).unwrap();
        assert_eq!(after.gid(), before.gid());
        assert_eq!(after.mode(), before.mode());
        drop(unready);
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_peer_that_connects_before_the_socket_is_given_is_refused() {
        let dir = scratch("early");
        let path = dir.join("m.sock");
        let unready = Unready::bind(path.clone()).unwrap();

        let early = |at: &Path| {
            std::os::unix::net::UnixStream::connect(at)
                .map_err(|e| e.kind())
                .err()
        };
        assert_eq!(early(&path), Some(io::ErrorKind::NotFound));
        assert_eq!(
            early(&unready.private.socket()),
            Some(io::ErrorKind::ConnectionRefused)
        );

        unready.give(Access::Owner).unwrap();
        let socket = unready.listen().unwrap();
        std::os::unix::net::UnixStream::connect(&path).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
        drop(socket);
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_name_taken_while_the_socket_is_given_is_neither_replaced_nor_changed() {
        let dir = scratch("taken");
        let path = dir.join("m.sock");
        let other = dir.join("seed");
        std::fs::write(&other, "").unwrap();
        std::fs::set_permissions(&other, std::fs::Permissions::from_mode(0o644)).unwrap();
        let mine = Group {
            said: "mine".to_owned(),
            gid: nix::unistd::getegid().as_raw(),
        };

        for access in [Access::Owner, Access::Group(&mine)] {
            let unready = Unready::bind(path.clone()).unwrap();
            std::os::unix::fs::symlink(&other, &path).unwrap();
            unready.give(access).unwrap();
            let refused = unready.listen().unwrap_err();
            assert_eq!(refused.kind(), io::ErrorKind::AlreadyExists, "{access:?}");
            assert_eq!(std::fs::metadata(&other).unwrap().mode() & 0o777, 0o644);
            assert!(
                std::fs::symlink_metadata(&path)
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
            std::fs::remove_file(&path).unwrap();
        }
        let left: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(left, vec![std::ffi::OsString::from("seed")]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_longest_path_a_socket_may_have_binds_when_its_name_has_5_bytes_or_more() {
        let dir = scratch("long");
        let name = "a.soc";
        let fits = |len: usize| {
            let long = dir.join("y".repeat(len)).join(name);
            SockAddr::unix(&long).is_ok().then_some(long)
        };
        let longest = (1..255).map_while(fits).last().expect("a path that fits");
        std::fs::create_dir(longest.parent().unwrap()).unwrap();

        let socket = Socket::bind(longest.clone(), Access::Owner).unwrap();

        std::os::unix::net::UnixStream::connect(&longest).unwrap();
        drop(socket);
        assert_eq!(
            std::fs::read_dir(longest.parent().unwrap())
                .unwrap()
                .count(),
            0
        );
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
