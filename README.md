# mesh

P2P mesh network layer in Rust, inspired by Anduril Lattice Mesh.
Status: MVP done (Phase 1 and 2); predefined nodes find each other on the segment (ADR 0004).
See docs/adr/0002 and 0003; what comes next is in docs/roadmap.md.

## Try it

Three nodes on localhost that find each other by multicast on the segment, with only
the trust list (ADR 0004):

    cargo build -p meshd
    for n in a b c; do head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' > $n.seed; done
    T=$(for n in a b c; do target/debug/meshd id $n.seed; done | paste -sd,)
    target/debug/meshd run --seed-file c.seed --listen 127.0.0.1:7103 --trust $T &
    target/debug/meshd run --seed-file b.seed --listen 127.0.0.1:7102 --trust $T &
    target/debug/meshd run --seed-file a.seed --listen 127.0.0.1:7101 --trust $T

Then type `status` or `send <id-of-c> hello` into A; C prints `deliver <id-of-a> hello`.
`scripts/discovery-demo.sh` runs this, kills one node with SIGKILL and shows it rejoin.

Static links instead, A - B - C, where A reaches C only through B:

    target/debug/meshd run --seed-file c.seed --listen 127.0.0.1:7103 --trust $T --no-discovery &
    target/debug/meshd run --seed-file b.seed --listen 127.0.0.1:7102 --dial 127.0.0.1:7103 --trust $T --no-discovery &
    target/debug/meshd run --seed-file a.seed --listen 127.0.0.1:7101 --dial 127.0.0.1:7102 --trust $T --no-discovery

## Use it from an application

Depend on `messaging-sdk` (ADR 0012). Entities are a standard type; you define only
your tasks, with serde:

    #[derive(Serialize, Deserialize)]
    struct GoTo { lat: f64, lon: f64 }
    impl Task for GoTo { const KIND: TaskKind = TaskKind::from_raw(7); }

    // the drone
    let drone = node.own("drone-1", Duration::from_secs(5))?.accepting::<GoTo>();
    drone.publish(&Entity::new(Template::Asset, "Quadcopter").at(Location::new(35.68, 139.76))).await?;
    let mut tasks = drone.tasks().await?;
    while let Some(offer) = tasks.next().await {
        let Some(Ok(goto)) = offer.spec::<GoTo>() else { offer.refuse("unknown").await?; continue };
        offer.start("flying").await?.succeed("arrived").await?;
    }

    // anyone else
    let task = node.request(&drone_id, Duration::from_secs(30), &GoTo { lat: 35.7, lon: 139.8 }).await?;
    let ending = task.finished().await?;

`cargo run -p messaging-sdk --example quickstart` runs both sides in one process.

## Setup

Requires rustup, plus `ast-grep`, `cargo-nextest`, `cargo-deny`:

    npm install -g @ast-grep/cli        # or: cargo install --locked ast-grep
    cargo install --locked cargo-nextest cargo-deny
    cargo xtask install-git-hooks

## Gates

    cargo xtask check    # fast gate, also runs on pre-push and when an agent stops
    cargo xtask ci       # full gate, what CI runs

See AGENTS.md (agent instructions), docs/rules.md (every rule and its enforcer),
docs/architecture.md (crate boundaries) and docs/adr/.
