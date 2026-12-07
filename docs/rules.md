# Rules

Every rule names what enforces it. A rule whose enforcer is "prose" is debt:
the second time it is broken, move it up a level with `/correct`.
Delete a rule once its mistake can no longer happen.

Enforcement levels, strongest first: architecture/types → lint/CI → tests → verification → prose.

| ID | Rule | Enforced by | Proven by |
|----|------|-------------|-----------|
| <a id="r-001"></a>R-001 | Time comes from an injected clock, never `Instant::now`/`SystemTime::now`/`elapsed()`. The real clocks are `messaging-runtime/src/sys.rs` and `coordination-node/src/sys.rs`, one per layer, and `messaging-link-memory/src/sys.rs`, the in-memory radio's, which delays what it carries; the netns harness's `coordination-node/examples/ddil_process/link_layer.rs` reads the wall time only to stamp a cell's clock file, a diagnostic no behaviour or verdict reads | clippy `disallowed_methods` (clippy.toml) | canary `no_wall_clock.rs` |
| <a id="r-002"></a>R-002 | No sleeping; state machines request timers, the runtime drives them (only in `messaging-runtime/src/sys.rs` and `coordination-node/src/sys.rs`, and in `messaging-link-memory/src/sys.rs`, where a shaped channel waits for a message to arrive) | clippy `disallowed_methods` | canary `no_sleep.rs` |
| <a id="r-003"></a>R-003 | Tasks and threads are spawned only through the runtime supervisor (`Supervisor::spawn` in `messaging-runtime/src/sys.rs`) | clippy `disallowed_methods` | canary `no_raw_spawn.rs` |
| <a id="r-004"></a>R-004 | Randomness comes from an injected, seedable RNG | clippy `disallowed_methods` | canary `no_os_rng.rs` |
| <a id="r-005"></a>R-005 | Deterministic iteration order: no `HashMap`/`HashSet` with RandomState | clippy `disallowed_types` | canary `no_hash_collections.rs` |
| <a id="r-006"></a>R-006 | Lints are silenced only with `#[expect(lint, reason = "...")]`, within a per-file budget | clippy `allow_attributes`, `allow_attributes_without_reason`; `xtask ratchet` | canary `no_allow_attribute.rs`, `no_expect_without_reason.rs`; xtask unit tests |
| <a id="r-007"></a>R-007 | No panics on input: no `unwrap`/`expect`/`panic!`/indexing in non-test code | clippy restriction lints (Cargo.toml) | canary `no_panicking_unwrap.rs` |
| <a id="r-008"></a>R-008 | No silent `as` casts | clippy `as_conversions` | canary `no_panicking_unwrap.rs` |
| <a id="r-010"></a>R-010 | model, messaging-wire and messaging-identity are pure (no I/O, no async runtime) | `xtask arch-check` (harness/arch.toml) | xtask arch unit tests |
| <a id="r-011"></a>R-011 | messaging-proto is sans-IO | `xtask arch-check` | xtask arch unit tests |
| <a id="r-012"></a>R-012 | Links are swappable: only the composition (messaging-node) depends on a concrete link | `xtask arch-check` | xtask arch unit test `concrete_link_leaking_into_runtime_is_rejected` |
| <a id="r-013"></a>R-013 | messaging-sim is deterministic: no runtime, sockets or OS randomness | `xtask arch-check` | xtask arch unit tests |
| <a id="r-014"></a>R-014 | Every workspace crate declares its allowed dependencies | `xtask arch-check` | xtask arch unit test `every_member_must_be_declared...` |
| <a id="r-015"></a>R-015 | Supply chain: known licenses, crates.io only, no OpenSSL, no yanked/advisory crates | cargo-deny (deny.toml) | — |
| <a id="r-016"></a>R-016 | Pure crates (model, messaging-wire, messaging-identity, messaging-proto, messaging-sim, coordination-proto, coordination-sim) never name OS-facing std APIs: `Instant`, `SystemTime`, `std::net`, `fs`, `thread`, `process`, `env`. std is not a dependency, so arch-check cannot see this | ast-grep `pure-crates-no-ambient-io` | ast-grep rule tests |
| <a id="r-017"></a>R-017 | Layers, lowest first: every product crate lives directly under a layer directory (`model/`, `messaging/`, `coordination/`, `api/`); no crate depends on a higher layer; any crate may depend on a model crate; a crate above the messaging layer depends on no messaging crate but messaging-node and messaging-sim, so not messaging-wire. Dev dependencies included, except that messaging-link-memory is allowed as a dev dependency only | `xtask arch-check` | xtask arch unit tests `crate_outside_the_layer_directories_is_rejected`, `mesh_crate_depending_on_coordination_is_rejected`, `upward_dev_dependency_is_rejected`, `model_crate_depending_on_a_messaging_or_coordination_crate_is_rejected`, `every_layer_may_depend_on_a_model_crate`, `coordination_dev_dependency_on_mesh_proto_is_rejected`, `coordination_dependency_on_mesh_wire_is_rejected`, `coordination_dev_dependency_on_mesh_link_memory_passes`, `coordination_normal_dependency_on_mesh_link_memory_is_rejected`, `api_crate_depending_on_coordination_node_passes`, `coordination_crate_depending_on_an_api_crate_is_rejected`, `api_dependency_on_mesh_wire_is_rejected`, `api_normal_dependency_on_mesh_link_memory_is_rejected`, `api_crate_naming_a_messaging_crate_it_does_not_declare_is_rejected` |
| <a id="r-018"></a>R-018 | The pure crates of R-016 and the link contract messaging-link have no `tracing` crate (any whose name starts with `tracing`) and no `log` in their shipped dependency tree: they say what happened as values in their outputs, or return the error, and messaging-runtime or coordination-node emits it | `xtask arch-check` (`[[forbid]]` R-018 in harness/arch.toml) | xtask arch unit tests `pure_crate_reaching_tracing_or_log_is_rejected_under_r018`, `repository_config_keeps_tracing_and_log_out_of_the_pure_crates_and_the_link_contract` |
| <a id="r-019"></a>R-019 | No product crate has `tracing-subscriber`, `tracing-opentelemetry` or an `opentelemetry*` crate in its shipped dependency tree: the application installs the subscriber or exporter; tests may, through a dev dependency. One exemption: meshd, the binary that is its process's entry point, ships `tracing-subscriber` and installs it; it ships no exporter either | `xtask arch-check` (two `[[forbid]]` R-019 entries in harness/arch.toml, the subscriber's with `except = ["meshd"]`) | xtask arch unit tests `product_crate_shipping_a_subscriber_or_an_exporter_is_rejected_under_r019`, `subscriber_as_a_dev_dependency_passes`, `entry_point_excepted_from_r019_may_ship_a_subscriber_but_not_an_exporter`, `forbid_rule_excepting_a_crate_that_is_not_a_member_is_rejected`, `repository_config_keeps_subscribers_out_of_every_product_crate_but_meshd_and_exporters_out_of_all`; meshd `tests/logs.rs` |
| <a id="r-020"></a>R-020 | No comments in product code, doc comments included: no `//`, `///`, `//!`, `/* */`, `/** */` or `/*! */` in any `.rs` file under `model/`, `messaging/`, `coordination/` and `api/` but tests and benches (the stubs api-grpc generates are written to the build directory, not the tree). The published API is mesh.proto, documented there; an example of Rust use is a test | ast-grep (harness/ast-grep/rules) | ast-grep rule tests |
| <a id="r-021"></a>R-021 | `unsafe` is forbidden | rustc `unsafe_code = "forbid"` | — |
| R-100 | Prefer making mistakes impossible over runtime checks | prose (AGENTS.md) | — |
| R-101 | Never weaken a check to get green: every test of the base of a pull request, once for each target of a workspace member that `cargo test` tests and compiles it, is still declared, by its name, in a file such a target compiles, not ignored and not `#[should_panic]` if it was not, and under no `#[cfg]` or `required-features` it was not, unless a human labels the head `weakening-approved` (the label approves only the head it is added on); a harness file changes only with its owner's review. A test that asserts less is still prose | `xtask guard` (the workflow `guard`); CODEOWNERS on harness files; prose (AGENTS.md) | xtask guard unit tests `fewer_tests_are_rejected_under_r101`, `a_test_newly_ignored_is_rejected_although_none_was_removed`, `a_test_replaced_by_another_is_reported_by_name`, `a_test_ignored_on_the_line_of_its_test_attribute_is_reported`, `a_test_module_switched_off_by_cfg_is_reported`, `a_test_file_switched_off_by_the_cfg_of_its_declaration_is_reported`, `a_test_file_no_module_declares_any_more_is_gone`, `the_tests_of_a_macro_invocation_switched_off_by_cfg_are_reported`, `a_cfg_inside_cfg_attr_is_reported`, `a_test_that_expects_a_panic_now_is_reported`, `the_manifest_says_which_targets_are_tested`, `a_test_moved_into_an_example_cargo_does_not_test_is_gone`, `attributes_under_cfg_attr_count_at_any_depth`, `the_inner_attributes_of_a_test_body_are_its_own`, `each_way_to_a_shared_file_keeps_its_own_cfgs`, `only_the_members_of_the_workspace_are_tested` |
| R-102 | Write a failing test before fixing a bug | prose (AGENTS.md) | — |
| R-103 | Done means `cargo xtask check` passes and there is evidence the behaviour works; a change that depends on the size of the mesh also needs the 100-node simulations | prose (AGENTS.md); on every pull request and push to main CI runs `cargo xtask ci-gate`, the 100-node simulations in four shares (`cargo xtask simulations --partition K/4`), the DDIL cells and their table (`cargo xtask ddil`) and `cargo xtask client-python`, and on every pull request the netns DDIL run (`cargo xtask ddil-netns`) and `cargo xtask guard` | — |
| R-104 | Design rationale goes in the commit message or the pull request, not in a document of its own: the prose documents of the repository are those `harness/documents.toml` lists, and those under `.claude/agents/` and `.claude/skills/` | `xtask documents` (in `xtask lint`) | xtask documents unit tests `a_document_nobody_listed_is_rejected_under_r104`, `the_extension_is_read_whatever_its_case_or_markup` |
| R-105 | The types of a particular application stay out of this repository; bodies and payloads are opaque bytes | prose (AGENTS.md) | — |
| R-106 | messaging-runtime and messaging-sim decide nothing: each drives one `messaging_proto::Core` per node, and state or a branch that decides what to tell the core belongs in messaging-proto | prose (AGENTS.md) | — |

## Why R-020 bans comments

Comments go stale, cannot be enforced, and give agents a place to justify shortcuts
("quick fix because..."). Intent belongs in names and types; behaviour in tests;
rationale in the commit message. Doc comments go too: no Rust crate is published,
the SDK is the gRPC client generated from mesh.proto, so the comments of mesh.proto
are the only API documentation, and what a doctest showed is a test.

## Adding or changing a rule

1. Enforce it at the highest level that works (see `/correct`).
2. Add a deliberate violation to `harness/canary` (clippy rules) or a rule test in
   `harness/ast-grep/rule-tests` (ast-grep rules) or a unit test in xtask (arch rules
   and xtask's own checks).
3. Make the error message name the rule ID and the fix.
4. Add the row above.
