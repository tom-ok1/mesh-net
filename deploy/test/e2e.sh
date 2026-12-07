#!/usr/bin/env bash
# The Debian package and deploy/ansible, end to end, on two bare Ubuntu devices:
# systemd containers built from deploy/test/Dockerfile, which Ansible reaches over
# SSH. .github/workflows/deploy.yml runs it; so can you, on Linux with docker and
# ansible-playbook, from the root of the repository, once these are built:
#
#   cargo xtask deb --revision 1
#   cargo xtask deb --revision 2
#   cargo xtask client-python
#   deploy/test/e2e.sh
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"

architecture=$(dpkg --print-architecture)
deb1=$(ls target/dist/meshd_*-1_"$architecture".deb)
deb2=$(ls target/dist/meshd_*-2_"$architecture".deb)
wheel=$(ls target/client-python/dist/meshd_client-*-py3-none-any.whl)
version=$(basename "$deb1" | sed -E 's/^meshd_(.*)-1_[a-z0-9]+\.deb$/\1/')

devices=(mesh-a mesh-b)
network=mesh-e2e
image=mesh-e2e-device
work=$(mktemp -d)

step() { printf '\n==== %s\n' "$*"; }
fail() { printf '\nFAIL: %s\n' "$*" >&2; exit 1; }

cleanup() {
    local status=$?
    if [ "$status" -ne 0 ]; then
        for device in "${devices[@]}"; do
            printf '\n==== the log of meshd on %s\n' "$device"
            docker exec "$device" journalctl -u meshd --no-pager -n 200 || true
        done
    fi
    docker rm -f "${devices[@]}" >/dev/null 2>&1 || true
    docker network rm "$network" >/dev/null 2>&1 || true
    rm -rf "$work"
}
trap cleanup EXIT

on() { docker exec "$@"; }
main_pid() { on "$1" systemctl show --property=MainPID --value meshd; }
status() { on "$1" meshd status --config /etc/meshd/meshd.toml --json; }
node_of() { status "$1" | python3 -c 'import json, sys; print(json.load(sys.stdin)["id"])'; }
reaches() {
    status "$1" | python3 -c 'import json, sys; sys.exit(int(sys.argv[1]) not in json.load(sys.stdin)["reachable"])' "$2"
}
apply() {
    ANSIBLE_NOCOLOR=1 ansible-playbook -i "$work/site.yml" deploy/ansible/apply.yml --become "$@"
}

# Fails unless the PLAY RECAP of the log in $1 shows no change on any host.
unchanged() {
    sed -n '/PLAY RECAP/,$p' "$1"
    if sed -n '/PLAY RECAP/,$p' "$1" | grep -E 'changed=[1-9]'; then
        fail "a run on a site already deployed changed something"
    fi
}

# Fails unless every device runs meshd as its node, reaching the other node.
converged() {
    for device in "${devices[@]}"; do
        [ "$(on "$device" systemctl is-active meshd)" = active ] || fail "meshd is not active on $device"
    done
    [ "$(node_of mesh-a)" = 1 ] || fail "mesh-a is not node 1"
    [ "$(node_of mesh-b)" = 2 ] || fail "mesh-b is not node 2"
    reaches mesh-a 2 || fail "mesh-a does not reach node 2"
    reaches mesh-b 1 || fail "mesh-b does not reach node 1"
}

fingerprint() {
    for device in "${devices[@]}"; do
        printf '%s seed %s pid %s\n' "$device" \
            "$(on "$device" sha256sum /var/lib/meshd/seed | cut -d' ' -f1)" "$(main_pid "$device")"
    done
}

step "two bare devices"
ssh-keygen -q -t ed25519 -N '' -f "$work/id"
docker build --quiet --tag "$image" --build-arg AUTHORIZED_KEY="$(cat "$work/id.pub")" deploy/test
docker network create "$network" >/dev/null
for device in "${devices[@]}"; do
    docker run --detach --name "$device" --hostname "$device" --network "$network" \
        --privileged --cgroupns=host --volume /sys/fs/cgroup:/sys/fs/cgroup:rw \
        --tmpfs /run --tmpfs /run/lock "$image" >/dev/null
done
for device in "${devices[@]}"; do
    for _ in $(seq 60); do
        state=$(on "$device" systemctl is-system-running 2>/dev/null || true)
        if [ "$state" = running ] || [ "$state" = degraded ]; then break; fi
        sleep 1
    done
    echo "$device: systemd $state"
done
address() { docker inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"; }

step "the controller: the meshd of the package, an issuer and a mesh"
dpkg-deb --extract "$deb1" "$work/controller"
"$work/controller/usr/bin/meshd" keygen --out "$work/issuer.seed" >/dev/null
mesh=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
cat > "$work/site.yml" <<EOF
all:
  vars:
    ansible_user: admin
    ansible_ssh_private_key_file: $work/id
    ansible_ssh_common_args: -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null
    ansible_python_interpreter: /usr/bin/python3
    meshd_version: "$version-1"
    meshd_deb_dir: $root/target/dist
    meshd_mesh: "$mesh"
    meshd_issuer_seed_file: $work/issuer.seed
    meshd_ledger: $work/ledger
    meshd_controller_bin: $work/controller/usr/bin/meshd
    meshd_socket_users: [app]
  hosts:
    mesh-a:
      ansible_host: $(address mesh-a)
      meshd_node: 1
    mesh-b:
      ansible_host: $(address mesh-b)
      meshd_node: 2
EOF
cat "$work/site.yml"

step "apply revision 1"
apply | tee "$work/apply-1.log"
converged

step "an application on mesh-b subscribes, one on mesh-a publishes"
for device in "${devices[@]}"; do
    docker cp "$wheel" "$device:/tmp/"
    on "$device" runuser -u app -- python3 -m venv /home/app/venv
    on "$device" runuser -u app -- /home/app/venv/bin/pip install --quiet "/tmp/$(basename "$wheel")"
done
on -i mesh-b runuser -u app -- tee /home/app/subscribe.py >/dev/null <<'EOF'
from google.protobuf.wrappers_pb2 import DoubleValue
import meshd_client

with meshd_client.connect() as mesh:
    with mesh.subscribe("sensor/**", DoubleValue) as events:
        print("subscribed", flush=True)
        for event in events:
            value = event.value.value if event.value is not None else ""
            print(event.kind, event.id, value, flush=True)
EOF
on -i mesh-a runuser -u app -- tee /home/app/publish.py >/dev/null <<'EOF'
from google.protobuf.wrappers_pb2 import DoubleValue
import meshd_client

with meshd_client.connect() as mesh:
    mesh.publish("sensor/temperature", DoubleValue(value=23.4), ttl=15)
EOF
on --detach mesh-b runuser -u app -- sh -c '/home/app/venv/bin/python /home/app/subscribe.py > /home/app/subscribe.out 2>&1'
for _ in $(seq 30); do
    if on mesh-b grep -q subscribed /home/app/subscribe.out 2>/dev/null; then break; fi
    sleep 1
done
# A publish that reaches mesh-a before mesh-b's subscription does is not routed to
# mesh-b, and a subscription fetches no current data, so mesh-a publishes until
# mesh-b has seen it.
for _ in $(seq 30); do
    on mesh-a runuser -u app -- /home/app/venv/bin/python /home/app/publish.py
    sleep 1
    if on mesh-b grep -q '23\.4' /home/app/subscribe.out; then break; fi
done
on mesh-b cat /home/app/subscribe.out
on mesh-b grep -q '^changed sensor/temperature 23\.4$' /home/app/subscribe.out \
    || fail "the subscriber on mesh-b did not see 23.4"

step "apply again: nothing changes, nothing restarts, no key is made"
before=$(fingerprint)
apply | tee "$work/apply-again.log"
unchanged "$work/apply-again.log"
[ "$(fingerprint)" = "$before" ] || fail "seed or MainPID changed: $before -> $(fingerprint)"
converged

step "dpkg upgrades meshd on mesh-a without stopping or starting it"
pid=$(main_pid mesh-a)
docker cp "$deb2" mesh-a:/tmp/
on mesh-a dpkg --install "/tmp/$(basename "$deb2")"
[ "$(main_pid mesh-a)" = "$pid" ] || fail "dpkg restarted meshd"
[ "$(on mesh-a systemctl is-active meshd)" = active ] || fail "dpkg stopped meshd"
running=$(on mesh-a readlink "/proc/$pid/exe")
echo "meshd $pid runs $running"
[ "$running" = "/usr/bin/meshd (deleted)" ] || fail "dpkg did not replace the binary meshd runs"

step "update to revision 2, killed once mesh-b installed it and before it restarted"
seeds=$(fingerprint | cut -d' ' -f1-3)
setsid ansible-playbook -i "$work/site.yml" deploy/ansible/apply.yml --become \
    -e "meshd_version=$version-2" > "$work/killed.log" 2>&1 &
run=$!
for _ in $(seq 1500); do
    if [ "$(grep -c 'TASK \[meshd : Write the configuration' "$work/killed.log")" -ge 2 ]; then break; fi
    kill -0 "$run" 2>/dev/null || { cat "$work/killed.log"; fail "the run ended before mesh-b's apply"; }
    sleep 0.2
done
# setsid made the run a process group of its own, so the kill takes its ssh
# connections too, as when the controller dies; never this script's group.
[ "$(ps -o pgid= -p "$run" | tr -d ' ')" = "$run" ] || fail "the run is not a process group of its own"
kill -KILL -- "-$run"
wait "$run" || true
cat "$work/killed.log"
for device in "${devices[@]}"; do
    printf '%s: dpkg holds %s, meshd runs %s\n' "$device" \
        "$(on "$device" dpkg-query --show --showformat='${Version}' meshd)" \
        "$(on "$device" readlink "/proc/$(main_pid "$device")/exe")"
done

step "the next run finishes the update"
apply -e "meshd_version=$version-2" | tee "$work/apply-2.log"
converged
[ "$(fingerprint | cut -d' ' -f1-3)" = "$seeds" ] || fail "a seed changed"
for device in "${devices[@]}"; do
    installed=$(on "$device" dpkg-query --show --showformat='${Version}' meshd)
    [ "$installed" = "$version-2" ] || fail "$device holds meshd $installed"
    running=$(on "$device" readlink "/proc/$(main_pid "$device")/exe")
    [ "$running" = /usr/bin/meshd ] || fail "$device runs $running"
done

step "apply revision 2 again: nothing changes"
apply -e "meshd_version=$version-2" | tee "$work/apply-2-again.log"
unchanged "$work/apply-2-again.log"

step "purging the package on mesh-b stops and disables meshd"
on mesh-b dpkg --purge meshd
if on mesh-b systemctl is-active meshd; then fail "meshd still runs after the purge"; fi
if on mesh-b test -e /etc/systemd/system/multi-user.target.wants/meshd.service; then
    fail "meshd is still enabled after the purge"
fi

step "passed"
