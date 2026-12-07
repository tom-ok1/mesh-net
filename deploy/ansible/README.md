# Deploy meshd to a site with Ansible

`apply.yml` installs meshd on every device of a site over SSH, gives each device its
key and member record, and starts it. Run the same command again to update the site:

	ansible-playbook -i site-a.yml deploy/ansible/apply.yml --become

The devices need no internet. After the run they link to each other over QUIC on UDP,
and the machine that ran Ansible is not in their path. An application on a device
reaches its own meshd at `/run/meshd/meshd.sock`.

## What you need

On the machine that runs Ansible, the controller:

- ansible-core 2.16 or later (`pip install ansible-core`).
- A meshd binary that runs there, which issues the member records. Set
  `meshd_controller_bin` when it is not `meshd` on your `PATH`.
- The packages `meshd_<version>_amd64.deb` and `meshd_<version>_arm64.deb`, from a
  release or from `cargo xtask deb --target <triple> --revision N`.
- The mesh's issuer: a seed from `meshd keygen --out issuer.seed`, a ledger file
  path, and a mesh id of 32 hex digits from `openssl rand -hex 16`. Keep one ledger
  for each mesh. The issuer seed never leaves the controller.

On each device:

- Ubuntu 22.04 or later, or Debian 12 or later, on amd64 or arm64, with systemd and
  `python3`.
- An SSH login with `sudo`. Ansible runs every step on the device as root.
- An IP address that the other devices reach on UDP port `meshd_listen`.

## Write the inventory

Copy `site-a.example.yml` and change it. Each host needs `ansible_host` and
`meshd_node`, a number from 0 to 65535 that no other host has.

| Variable | Default | Meaning |
|----------|---------|---------|
| `meshd_version` | (required) | The Debian version to run, such as `0.0.0-1` |
| `meshd_deb_dir` | the checkout's `target/dist` | The controller directory that holds the packages |
| `meshd_mesh` | (required) | The mesh id, 32 hex digits |
| `meshd_issuer_seed_file` | (required) | The issuer's seed, on the controller |
| `meshd_ledger` | (required) | The issuer's ledger, on the controller; created if absent |
| `meshd_controller_bin` | `meshd` | The meshd that runs `meshd issue` on the controller |
| `meshd_listen` | `7300` | The UDP port of QUIC, the same on every device |
| `meshd_dial` | every other host at `ansible_host:meshd_listen` | The addresses meshd keeps a link to |
| `meshd_socket_users` | `[]` | The device users that may open the socket; each must exist |
| `meshd_revision` | `1` | The revision of the host's record; see key rotation below |

With the default `meshd_dial`, each `ansible_host` must be an IP address. An IPv6
address is written in brackets for you.

## What a run does

The run has three plays.

1. Enroll runs on every device at once. A device with no meshd package gets the
   package of `meshd_version`, which makes the user `meshd` and starts nothing. A
   device with no `/var/lib/meshd/seed` gets one from `meshd keygen`, run as the
   user `meshd`. An existing seed is never replaced. Then one task on the controller
   issues each device's record into the ledger, one device after another, with
   `meshd issue`. A record that the ledger already holds is not issued again.
2. Apply runs on one device at a time, in inventory order. It copies the package to
   `/var/lib/meshd-deploy/` and installs it when dpkg holds another version. It
   writes `/etc/meshd/meshd.toml` with every record of the ledger inline. Before the
   new file replaces the old one, `meshd check-config` must accept it, so a bad
   configuration never reaches meshd. meshd restarts only when it is not active,
   when dpkg replaced its binary, or when its configuration is newer than its
   socket. Then the run checks that meshd answers `meshd status` as its own node,
   and that it reaches every other device whose meshd ran before the run. Only then
   is meshd enabled at boot.
3. Converge runs on every device at once. It waits until each device reaches every
   other device of the run.

A run that finds the site as it should be changes nothing and restarts nothing.
Every step reads the device, not what an earlier run meant to do. A run killed at
any point is finished by the next run.

## When a device does not come up

When a step of apply fails on a device, the run rolls that device back. It installs
the package that ran before, puts back the configuration that ran before, restarts
meshd, and checks it again. Then the run fails, and no later device is touched.

Apply keeps the package of the current version and the package it replaced in
`/var/lib/meshd-deploy/`. The previous configuration is kept as a backup beside
`/etc/meshd/meshd.toml`.

## Rotate a key

The deployment never rotates a key for you. When a device's seed changes, enroll
fails that device and prints the command that rotates the key. Run it on the
controller with a revision above the node's last one, set `meshd_revision` to that
revision for the host, and run `apply.yml` again. Every device then restarts with
the new record.

## Test the deployment

`deploy/test/e2e.sh` runs this playbook against two systemd containers and checks
each behaviour above. `.github/workflows/deploy.yml` runs it on pull requests.
