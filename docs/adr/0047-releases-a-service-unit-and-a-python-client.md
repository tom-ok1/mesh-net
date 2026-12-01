# 0047: A tag releases meshd with a service unit, and a Python client package

Status: proposed. Amends ADR 0027 ("Not decided here": client packages, a service
unit; "This repository ships the contract, not the clients"). The configuration file the unit starts meshd
with, `meshd keygen` and where a seed may be kept are ADR 0045's.

## Context

Nothing is distributed. To run a node an operator installs rustup, builds the
workspace, and writes a service of his own around `meshd run`. To call it from
Python he installs grpcio-tools, runs `protoc` over two include paths, puts the
output on `PYTHONPATH`, and has to know that a client on gRPC's C core must set
`grpc.default_authority` or every call ends `INTERNAL` (ADR 0027). ADR 0027 left
"client packages" and "a service unit" undecided, and said the repository ships
the contract, not the clients.

What the dependency tree asks of a release build, measured on 2026-12-01: meshd
links ring, which compiles C and assembly, and nothing else outside Rust. For
`x86_64-unknown-linux-gnu` it builds with the C compiler every runner has and
links libc and libgcc_s only. For `x86_64-unknown-linux-musl` it does not build
without a musl C compiler (`failed to find tool "x86_64-linux-musl-gcc"`).

## Decision

### A release is a tag, and one version

- A release is the tag `vX.Y.Z` on a commit whose workspace version
  (`[workspace.package] version` in Cargo.toml) is `X.Y.Z`. The Python client's
  version in `clients/python/pyproject.toml` is the same. `cargo xtask dist` and
  `cargo xtask client-python` refuse to run when the two differ, and refuse a
  `--tag` that is not `v` and that version. The version is three numbers: one
  with a pre-release or a build part (`0.1.0-rc.1`) is refused, since cargo
  writes it one way and Python another (`0.1.0rc1`), and the files of a release
  are found by its version. A release is made by setting the two
  versions, merging, and pushing the tag; nothing else is edited.
- `.github/workflows/release.yml` runs on a pushed tag `v*`. Three jobs: `meshd`
  for each target, `client-python`, and `release`, which downloads what the other
  two uploaded, checks every SHA-256, writes them to one `SHA256SUMS` and creates
  the GitHub release of the tag as a draft with `gh release create --draft
  --verify-tag --generate-notes`: the owner decided on 2026-12-01 that the workflow
  publishes nothing, so a person reads the draft and publishes it. Only `release` holds `contents: write`; the workflow's default
  is `contents: read`, and the jobs that build run no step with a token that can
  write.
- Run by hand (`workflow_dispatch`) the workflow builds, packs and tests the same
  files, names no tag, and leaves them as artifacts of the run. The job `release`
  does not run.
- Actions are pinned as ci.yml pins them, by major version. The tag reaches a
  script only as the environment variable `GITHUB_REF_NAME`, never spliced into it.
- The release jobs restore no build cache: what is released is built from the
  commit and Cargo.lock (`--locked`) alone.

### What a release holds

`cargo xtask dist [--target T] [--tag vX.Y.Z]` builds meshd in release mode for
one target and writes `target/dist/meshd-<version>-<target>.tar.gz` and its
`.sha256`. Before it packs, it runs the binary it built: `meshd keygen` for a
scratch issuer and a scratch node, `meshd issue` for the node's record, and
`meshd check-config --config packaging/meshd.toml` with the scratch seed, mesh,
issuer and ledger as flags, since the sample names none of its own (ADR 0044), so a
release whose sample configuration `meshd run` would refuse is not made. The
archive holds one directory of that name:

| File | What it is |
|------|------------|
| `meshd` | the binary |
| `proto/mesh/v1/mesh.proto` | the contract, at the path its package gives it, so `-I proto` generates a client |
| `systemd/meshd.service`, `sysusers.d/meshd.conf` | the service unit and its user |
| `meshd.toml` | the configuration the unit starts meshd with (`packaging/meshd.toml`) |
| `examples/meshd.toml` | every key of the configuration file at its default (ADR 0045) |
| `README.md`, and `LICENSE*` when the repository has them | |

- Targets: `x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`, each built
  on a runner of its architecture (`ubuntu-22.04`, `ubuntu-22.04-arm`). Nothing is
  cross-compiled, so ring needs no cross C compiler. The runner is the oldest
  Ubuntu offered, because the glibc a binary asks for is at most the one it was
  linked against: 2.35 there. Built on glibc 2.39 on 2026-12-01, meshd asked for
  2.34.
- No musl target. It needs a musl C compiler on the runner for ring, and meshd on
  musl has never run; discovery reads the interfaces through libc.
- The binary is as `cargo build --release` leaves it: not stripped, no profile of
  its own.
- The release also holds the Python client's wheel and sdist.

### The service unit

`packaging/systemd/meshd.service` runs `meshd run --config /etc/meshd/meshd.toml`
from `/usr/local/bin`, where a file installed by hand belongs; a distribution's
package would move it to `/usr/bin`.

- **A user and a group `meshd`**, made by `sysusers.d/meshd.conf`, not
  `DynamicUser`. The socket is the access control (ADR 0027): the unit sets
  `UMask=0007` and `RuntimeDirectoryMode=0750`, so the socket and its directory
  belong to the group `meshd`, and an application may use the node when it is in
  that group (`SupplementaryGroups=meshd` in its own unit, or `usermod -aG`). That
  needs a group whose name outlives the service, which a dynamic user does not
  have. Prior art: `docker.sock` and the group `docker`, libvirt's socket.
- **The seed is `/var/lib/meshd/seed`** (`StateDirectory=meshd`, mode 0700), and
  the unit makes it at the first start: `ExecStartPre` runs `meshd keygen --out`
  when the file is absent or empty, removing the empty one first since `keygen`
  writes over nothing, and never otherwise.
  `meshd public-key --seed-file` prints the key the mesh's issuer needs. Since
  ADR 0044 a seed alone starts no node: meshd ends until `/etc/meshd/meshd.toml`
  names the mesh and its issuer and `/etc/meshd/members` holds a record of the
  node's key, and the unit starts it again every two seconds meanwhile. README.md
  therefore has the operator make the seed as the user `meshd` and get the record
  before the unit is enabled; the unit's own `keygen` is for the host where that
  was skipped. Prior art: sshd's host keys
  (`ssh-keygen -A` before the first start). `/etc/meshd` is read-only to the
  service, so a seed there could not be made by it.
- **The socket is `/run/meshd/meshd.sock`** (`RuntimeDirectory=meshd`). systemd
  removes the directory when the service stops, however it stopped, so a socket
  left by a killed meshd never refuses the next start.
- **`Restart=on-failure`**, `Type=exec`: meshd does not notify, so "started" means
  the binary was executed.
- **Hardening** as daemons commonly ship: `NoNewPrivileges`, an empty capability
  set (7300 is no privileged port), `ProtectSystem=strict`, `ProtectHome`,
  `PrivateTmp`, `PrivateDevices`, the `Protect*` of kernel, clock, hostname and
  control groups, `RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6 AF_NETLINK`
  (netlink is how libc lists the interfaces), `MemoryDenyWriteExecute`,
  `SystemCallFilter=@system-service` without `@privileged` and `@resources`.
- **No `PrivateNetwork`, no `IPAddressDeny`.** Discovery is IPv6 link-local
  multicast on the real interfaces, and links are QUIC to addresses the unit
  cannot know.
- It orders itself after `network-online.target`. Interfaces that come up later
  are found by discovery's own poll.

### A Python client package

`clients/python/` is the package `meshd-client`, imported as `meshd_client`. It
amends ADR 0027's "ships the contract, not the clients" for Python only, because
the contract alone did not tell a Python user about the authority.

- **The stubs are generated when the package is built**, by grpcio-tools as a
  build dependency, from the repository's one `mesh.proto`. They are not checked
  in, for ADR 0027's reason: they would drift from the `.proto`. An sdist carries
  a copy of `mesh.proto`, made when the sdist is, so a wheel can be built from it
  outside the repository; no copy is checked in.
- **The stubs keep their own module path, `mesh.v1.mesh_pb2` and
  `mesh.v1.mesh_pb2_grpc`.** `protoc` writes absolute imports, and a message
  registers under the path of its `.proto`: an application that also generated
  `mesh/v1/mesh.proto` itself then loads the same file once, where a copy under
  `meshd_client/` would be a second definition of `mesh.v1.*` that protobuf
  refuses. The wheel therefore installs a top-level package `mesh`.
  `mesh/v1/mesh.proto` is installed beside the stubs, for its comments.
- **What the wheel requires is what its generator requires.** Generated stubs
  refuse a grpcio or protobuf older than the tools that wrote them, so `setup.py`
  copies those two requirements from the grpcio-tools it ran. A wheel built with
  newer tools requires a newer grpcio.
- **The package is thin.** `connect(socket_path)` returns the generated stub on a
  channel that names an authority, usable in a `with`, and percent-encodes the
  path, which gRPC reads as a URI (a `?`, a `#` or `%41` in it would name another
  file); `channel(socket_path,
  asyncio=True)` is the same channel for `grpc.aio`; `pb` is `mesh_pb2`;
  `type_name(Message)` is the full name meshd is told. No wrapper over entities or
  tasks: every call is the generated one.
- **`cargo xtask client-python`** builds the sdist, builds the wheel from that
  sdist, installs the wheel in a virtual environment under `target/client-python`,
  and runs `clients/python/tests` against the installed wheel and a meshd built
  from the same commit. The tests start real meshd processes on sockets in a
  temporary directory: one node for the calls that need one, two nodes linked over
  QUIC on loopback for a task that runs from one on an entity served at the other.
- **CI runs it**, as a job `client-python` of its own on every pull request and
  push to main, not as a step of `cargo xtask ci`: it needs Python and the package
  index, which no gate needs (ADR 0020, ADR 0028). The release runs the same
  command and attaches the two files it leaves.
- The release attaches the wheel and the sdist to the GitHub release. `pip
  install` takes the wheel's URL.

### Considered and not chosen

- **cargo-dist** (now `dist`). It generates this workflow, installers and the
  checksums. It also owns the workflow file it generates and adds a tool and its
  configuration to a repository whose every command is an xtask; two targets and
  one tarball are forty lines of xtask.
- **`cross` or `cargo-zigbuild` for aarch64.** A container or a second toolchain
  to compile ring's C; a native runner needs neither.
- **A `.deb` or `.rpm`.** The conventional end state, and what would run
  `systemd-sysusers` and place the files itself. It is a package per distribution
  to test; the tarball holds the same files at the paths a package would use.
- **`DynamicUser=yes`.** No user to create. The socket would belong to a group
  that has no name between starts, so either root alone or everyone could use the
  node.
- **Socket activation** (`meshd.socket`). systemd would own the socket and its
  permissions. meshd binds its own socket and refuses one that exists (ADR 0027);
  taking one from systemd is a change to meshd.
- **An install script in the archive.** Six commands the README shows; a script
  run as root from a tarball is one more thing to trust.
- **Checking the Python stubs in.** One `pip install` without a build step. They
  drift, and they pin every user to the grpcio of whoever generated them last.
- **Generating into `meshd_client/` with rewritten imports.** No top-level `mesh`
  package; two definitions of `mesh.v1` in a process that also has its own stubs.
- **`buf` and a generated SDK registry.** A service outside the repository holds
  the contract.
- **A version from the tag alone** (setuptools-scm, `--version` given to dist).
  The binary and the wheel would not know their version when built from a
  checkout without tags; Cargo.toml would say `0.0.0` for ever.

### Not decided here

- Publishing the wheel to PyPI. It needs an account, the name `meshd-client` and a
  trusted publisher; the release job would gain `id-token: write`.
- A container image.
- Signatures or build provenance (`actions/attest-build-provenance`, cosign).
  The SHA-256 sums say a download is intact, not who built it.
- A musl build, a `.deb`, macOS. Windows stays as ADR 0027 left it.
- Client packages for TypeScript and Go.
- Typed wrappers over entities and tasks in Python.
- What meshd prints for `--version`.

## Consequences

- An operator installs a node from one download and six commands, without Rust,
  and its key is made on the machine it stays on.
- A Python application is `pip install` and `connect(path)`. It never sees the
  authority, and when tonic accepts the percent-encoded one the option is removed
  in one place; a test says when (it fails once a bare channel is accepted).
- The repository now ships a client, and has to keep it working: `mesh.proto`
  changes are followed by the Python tests in CI, as meshd's are by its own.
- CI needs the Python package index for one job. When it is down that job fails
  and the gates do not.
- A release is only as good as its two runners: the aarch64 one is free for
  public repositories only.
- The binary runs where glibc is 2.35 or later (Ubuntu 22.04, Debian 12), and
  nothing promises it runs on an older one.
- A wheel requires the newest grpcio of the day it was built.
- The version is in two files that must agree, and a tag that disagrees with them
  fails before anything is built.
- `/usr/local/bin/meshd`, `/etc/meshd/meshd.toml`, `/var/lib/meshd/seed` and
  `/run/meshd/meshd.sock` are now paths users have on disk. Changing one is a
  change to every installed node.

## Enforced by

- xtask unit tests, in `cargo xtask check`:
  `everything_an_archive_packs_is_in_the_repository`,
  `the_repository_is_one_version`,
  `a_tag_that_is_not_the_version_is_refused`,
  `a_python_client_of_another_version_is_refused`,
  `the_unit_starts_meshd_on_the_paths_the_sample_configuration_names`.
- The CI job `client-python` (`cargo xtask client-python`): the sdist holds the
  contract, the wheel builds from it and installs, and `clients/python/tests` pass
  against real meshd processes, among them
  `test_a_channel_without_the_authority_is_refused_which_is_why_connect_names_one`
  and `test_a_task_runs_from_one_node_on_an_entity_served_at_another`.
- `cargo xtask dist`, on each target, at each release and each run of the
  workflow by hand: the binary it built takes `packaging/meshd.toml`
  (`meshd check-config`). `release.yml` then unpacks the archive, checks its sum
  and runs the packed binary.
- Nothing starts the unit under systemd, in CI or anywhere: that meshd runs under
  its hardening was not tried, only that systemd reads the unit
  (`systemd-analyze verify`) and that its two commands do what it expects of them
  when run by hand. This is accepted until a node is installed from a release.
- That the release jobs hold no more permission than they need is review
  (CODEOWNERS on `.github/`).
