# Changelog

All notable changes to Melin Exchange Core are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
the project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Every published crate in the workspace shares a single version number, so an
entry here covers all of them.

While the project is at `0.x`, a minor release may contain breaking changes.
Anything that breaks a deployment or a Rust dependent is called out under
**Changed** or **Removed**. Releases before 0.16.0 predate this file; their
tags carry the release notes.

The node runtime — journaling, replication, transport, `--cores` and the other
server flags it owns — comes from the Melin sequencer. Its own changelog has the
full detail behind entries marked *(sequencer)*.

## [Unreleased]

This release adopts sequencer 0.23.0; the
[0.23.0 section of its
changelog](https://github.com/melin-engine/melin/blob/main/CHANGELOG.md#0230---2026-12-07)
has the detail. Upgrading is a cluster-wide stop: the replication
protocol (9) and the raft control-plane protocol (1) both change, so
stop every node, upgrade all of them together, and restart on the
existing journals and snapshots. An older release refuses a journal or
snapshot written by this one, and a node refuses a peer of another
release in either direction. Upgrade clients and gateways with the
nodes as before.

### Changed

- **Exchange Core is Apache-2.0** (was BUSL-1.1), every crate in the
  workspace. Everything published under BUSL-1.1 before, releases up
  to and including 0.21.0 and the repository's earlier commits alike,
  is licensed under Apache-2.0 as well, without waiting for its Change
  Date. No commercial licence is needed for production use of any
  version. Contributions are accepted under Apache-2.0 too, and no
  longer need a Contributor License Agreement.
- **A replica whose output differs from its primary's stops the whole
  cluster** *(sequencer)*. Every node digests the reports it produces;
  a mismatch fences every node, writes a marker beside its journal,
  and a node with that marker refuses to start. The way back is a new
  cluster. `--no-output-digests` turns the checking off, with a
  warning at startup. `melin_output_checks_total` on a replica's health
  endpoint counts the windows found equal to its primary's.
- **Snapshots are written in framing version 5**, which records the
  time last handed to the application. Versions 1 to 4 are still read;
  a release before this one cannot read a version 5 snapshot.
- **A cluster has at most three raft voters** *(sequencer)*: the
  primary and one per replica slot. A node refuses to start with more
  `--raft-peer` entries, or with a stored membership holding more
  voters.
- **The last surviving replica no longer auto-promotes** under
  `--raft-auto-promote`; a replica that has lost its majority refuses
  and recovery is a manual `PROMOTE`.
- **Journal disk reservation is per journal**, sized from the node's
  `--max-journal-mib` threshold. The `MELIN_JOURNAL_PREALLOC_MIB`
  environment variable is removed.
- **New node flags** *(sequencer)*: `--ring-capacity` (input and
  output ring slots, default unchanged), `--no-output-digests`, and a
  `p` wait suffix in `--cores` (for example `journal-seq=7p`) for
  idle threads that park instead of spinning. Unpinned threads now
  park when idle too.
- **The sequencer's crates are now Apache-2.0** (was BUSL-1.1),
  including earlier releases; no commercial licence is needed for
  production use. Key handling moves to ed25519-dalek 3; keys and
  signatures are unchanged on the wire, so clients and nodes on either
  side of the upgrade still authenticate each other.
- **Rust dependents:** code that builds the sequencer's pipeline or
  journal APIs directly (`build_pipeline_with_replication`,
  `JournaledApp::create`/`recover`, `run_receiver`, `Sender`,
  `ReplicaControlPlane::new`) needs the new `TickWatermark`,
  `RingCapacity`, `Prealloc` and `DivergenceLatch` arguments.

## [0.21.0] - 2026-10-21

This release adopts sequencer 0.21.0; the
[0.20.0](https://github.com/melin-engine/melin/blob/main/CHANGELOG.md#0200---2026-10-19)
and [0.21.0](https://github.com/melin-engine/melin/blob/main/CHANGELOG.md#0210---2026-10-21)
sections of its changelog have the detail. Upgrading is a cluster-wide stop: the replication protocol
and the snapshot format change, so stop the cluster, upgrade every node, and
restart on the existing journals and snapshots. An older release refuses a
journal or snapshot written by this one rather than misread it. Upgrade
clients and gateways with the nodes: the client wire protocol changes, and
a client refuses a node of another protocol at the handshake, before it
signs anything. The FIX gateway then logs a warning naming both versions
and logs the FIX client out with `exchange unavailable`.

### Added

- **Degraded acks.** A primary that has lost its last replica no longer
  holds the replies it owes indefinitely: once the halt has lasted
  `--degraded-ack-grace-ms` (2 s by default), each is sent as soon as the
  primary's own disk holds it, ending in the new `BatchEndDegraded` frame
  (tag `0x0A`). `--no-degraded-acks` keeps the previous behaviour, and
  `melin_degraded_acks_total` counts them *(sequencer)*. See "Halt on
  Replica Disconnect" in the operations guide.
- **`ClientError::Degraded`** in `melin-ec-client`: `send_request`
  reports a degraded reply as this error, carrying the reply's responses,
  so it is never taken for a full acknowledgement. `query_stats` and
  `synchronize_request_seq` take a degraded answer as it is. The admin and
  TUI tools show a degraded reply's reports, flagged `DEGRADED ACK`.
- **`degraded_acks` in the bench's outcomes**, printed and in its JSON: a
  replicated run that counts any did not measure the policy it was set up
  for.
- **Counters for the requests a node answers without applying them**, on
  `/metrics`: `melin_requests_shed_total`, `melin_requests_refused_total`
  by `kind`, `melin_requests_filtered_total`, and the parked-connection
  gauge and counter `melin_connections_parked` and
  `melin_connection_parks_total` *(sequencer)*. See the health endpoint's
  metrics in the operations guide.

### Changed

- **Client protocol 1: every request carries an ID, and is answered once,
  naming it** *(sequencer)*. Wire-breaking: upgrade every client, the FIX
  gateway and the market-data gateway with the nodes. The node's challenge
  carries the protocol version ahead of its nonce. A request is
  `[len][0x0B][id: u64][body]`, and after the handshake anything else
  closes the connection. `BatchEnd`, `BatchEndDegraded` and `ServerBusy`
  carry the ID of the request they answer, and a new `Refused` frame
  (`0x0C`) answers a request the node refuses, with a kind and a reason.
  Replies to accepted requests still arrive in request order, but a request
  the node does not apply may be answered ahead of earlier ones, so a
  pipelining client pairs answers by ID. A request shed on a full input
  ring takes the requests buffered behind it with it, each answered
  `ServerBusy`, and the connection is kept, on DPDK too. See "Request IDs"
  in the wire protocol guide.
- **`melin_ec_protocol::codec`'s request framing carries the ID**:
  `encode_request(request, id, seq, buf)`, and `decode_request` returns
  `(id, seq, request)`. Source-breaking.
- **`melin_ec_client::ClientError`** gains `Refused { kind, reason }`, for
  a request the node refused, and `ProtocolVersion { node, client }`, for a
  node of another client protocol; `RefusalKind` is re-exported.
  `ServerBusy` now means the request was not applied and may be resent on
  the same connection. A late answer to a request whose call timed out is
  discarded by the next call, which returns its own answer, where it used
  to be taken for that call's. Source-breaking for an exhaustive `match`.
- **`melin_ec_market_data::cold_start::SnapshotError`** gains
  `RequestAnswer`, for a `ServerBusy` or `Refused` frame on the event feed,
  which only ever answers a client's own request. Source-breaking for an
  exhaustive `match`.
- **The event feed's batch ends name request 0**, whichever client's
  request they close: a request's ID belongs to its connection. Each grows
  by the eight bytes of the ID.
- **The reasons a node gives for refusing a request reach its client**, and
  read as messages to it: `only a trader key may trade` where the log said
  `non-trader attempted trading`.
- **The bench pairs answers with requests by ID.** A shed request leaves
  the window unmeasured, counted under `server_busy` (printed as `shed
  (busy)`); a refused one fails the run, as the bench's keys may send every
  request it makes, and so does an answer naming no request in flight, on
  DPDK as on kernel TCP.

- **The ack policy is journaled** *(sequencer)*. `ACK-POLICY` replies `OK`
  once the switch is journaled, which can be before it is in force; it
  takes effect once the nodes the previous policy relied on hold it. A
  primary starts under the policy its journal last recorded, and journals
  its `--ack-policy` when that differs. `ACK-POLICY disk` sent while no
  replica is connected takes effect at once and lifts the write halt. A
  node without `--replication-bind` refuses a policy that needs a replica.
  **Failover runbooks need a change:** `PROMOTE` answers before the node
  serves as primary, and an `ACK-POLICY disk` sent in between is only
  staged (`OK staged`), which no longer releases replies or lifts the
  halt. Resend it until the reply is a plain `OK`. Scripts driving the
  admin endpoint must also handle the new `ERR ACK-POLICY not journaled:
  <cause>` reply, which asks for a resend when the input ring stayed full.
- **`--max-connections` must be between 1 and 8192**; `0`, which meant
  unlimited, is refused at startup. It also sizes the kernel-TCP
  transport's I/O rings, and a node that cannot create them refuses to
  start, naming `RLIMIT_MEMLOCK` *(sequencer)*. A deployment passing
  `--max-connections 0` must pick a cap.
- **The event feed trails the replies.** It sees an event only once the
  event holds the copies the ack policy demands, so a crash or failover
  can no longer take back a trade subscribers had seen; the feed stalls
  with the replies while the policy cannot be met *(sequencer)*. The
  exception is degraded acks: the events behind them reach the feed once
  released, unmarked, as they reach FIX clients. A venue whose feed is
  authoritative should run with `--no-degraded-acks`.
- **`melin_ec_client::ClientError` has a new variant**, `Degraded`.
  Source-breaking for an exhaustive `match` on it.
- **`melin-ec-replication-bench --ack-policy` is journaled** ahead of the
  generated events, as replicas now learn the policy from the journal, and
  the bench waits for every replica to stream live rather than to connect.
- **`--snapshot-path` is the node's one snapshot location**: recovered
  from at startup by a primary and a replica alike, sent to a replica that
  needs a resync, and written by the shadow exchange. A node refuses to
  start on a snapshot location it cannot use: a directory, a missing
  directory, the journal path, or an empty explicit path while a snapshot
  sits at the default `<journal>.snapshot` on a node with no journal
  *(sequencer)*.

### Deprecated

- **`scripts/server-setup.sh`, `scripts/server-deploy.sh`,
  `scripts/lan-bench-suite.sh` and `scripts/lan-bench.sh`**, in favour of
  the sequencer's `scripts/bench/` copies: its `server-setup.sh` and
  `server-deploy.sh` prepare bench hosts, and its `lan-bench-suite.sh`
  benchmarks this exchange as its `ec` application. Each deprecated script
  prints a warning and still runs. See "Reproducing Published Benchmarks"
  in the benchmarking guide.

### Removed

- **`--snapshot`.** A command line that still carries it is refused. It
  was read only at a primary's startup, while the shadow exchange kept
  writing to `--snapshot-path` (or `<journal>.snapshot`), so that file is
  the freshest snapshot. With `--snapshot-path` set, drop `--snapshot`.
  With `--snapshot X` alone, move the current `<journal>.snapshot` to the
  location you want and set `--snapshot-path` to it; to restore a backup,
  copy it to the snapshot path *(sequencer)*.
- **`ClientError::EngineError`**, and the bench's `engine_errors` outcome
  and JSON key. No node ever sent the frame, whose tag is retired
  *(sequencer)*.

### Fixed

- **A request the node refuses is answered** *(sequencer)*. A request its
  key's role may not send, or one the exchange cannot decode, used to be
  dropped without a reply, so the client waited out its own timeout: an
  operator query sent from a trader key looked like a hung node.
- **The FIX gateway answers every message the exchange turns away.** An
  order or cancel the exchange shed under load was logged and dropped,
  leaving the FIX client waiting for an answer that never came; it is now
  rejected as the engine's rejections are, with a `Text` asking for a
  resend. `fix_gateway_exchange_busy_total` and
  `fix_gateway_exchange_refused_total` count them, and the gateway warns
  at most once a second per session. See "Translation to Melin" in the FIX
  gateway guide.
- **FIX position reports answer the request they belong to.** The gateway
  paired them with RequestForPositions messages in arrival order, so a
  position query the node dropped gave every later report the previous
  request's `PosReqID`.
- **A refusal no longer waits behind a write the ack policy holds**
  *(sequencer)*. With degraded acks off, a write refused while halted
  waited behind an earlier held write until a replica came back.
- **A node whose state exceeds 256 MiB can take snapshots.** That was the
  sequencer's limit, and an exchange of about 100,000 accounts (around
  480 MB of state) failed every save, logged an error each interval, and
  recovered by replaying its whole journal. The limit is now 1 TiB. A load
  still reads the snapshot into memory whole *(sequencer)*.

## [0.19.0] - 2026-10-10

This release adopts sequencer 0.19.0 and its application-defined client
roles; the [0.19.0 section of its
changelog](https://github.com/melin-engine/melin/blob/main/CHANGELOG.md#0190---2026-10-10)
has the detail. The node runtime now keeps only the two roles it acts on,
`operator` and `replication`, and the exchange declares its own. Every
existing `authorized_keys` file loads unchanged, and each role may send
exactly what it could before. Upgrading is a cluster-wide stop: the
release changes the replication protocol, and nodes on different versions
refuse each other at the handshake, so stop the cluster, upgrade every
node, and restart on the existing journals and snapshots, which need no
migration.

### Added

- **The exchange's access model, in `melin_ec_protocol::role`.**
  `ExchangeRole` holds the exchange's own roles, `trader`, `custodian` and
  `readonly`, under the tokens key files already use.
  `Request::category` places every request in one `RequestCategory`
  (connection, trading, fund management, administration), and
  `RequestCategory::admits` says which roles may send it. Both are
  exhaustive matches with no default: a new request or role does not
  compile until someone decides who may send it, where a request left out
  of the old operator and fund-management lists was open to every trader
  key. The node enforces exactly this rule.

### Changed

- **A keys file naming an unknown role reports it as a role.** The node
  still refuses to start, and the error now reads `unknown role 'x'
  (expected operator, replication, trader, custodian, readonly)` where it
  said `unknown permission` *(sequencer)*. Handshake logs name a key's role
  by its token in the file, `trader` rather than `Trader` *(sequencer)*.
- **`melin-ec-keygen` takes a role, checked as the node checks it.** It
  validates the role with the node's own keys-file parser before writing
  anything, so a line it prints always loads, and a refused role leaves no
  files behind. The error is the node's, listing every valid role.
- **`melin_ec_server::RequestDecoder` decodes for `ExchangeRole`.** It
  declares `type Role = ExchangeRole`, and `decode` takes a
  `ClientRole<ExchangeRole>` in place of the sequencer's `Permission`,
  which is gone along with `can_trade` and `can_manage_funds`
  *(sequencer)*. Source-breaking for a Rust dependent that calls the
  decoder directly: pass `ClientRole::Operator` or
  `ClientRole::App(ExchangeRole::Trader)` and the like. A keys table built
  by hand is parsed with `AuthorizedKeys::parse::<ExchangeRole>`. A
  refused trading request now logs `non-trader attempted trading`.
- **`melin-ec-protocol` depends on `melin-app`,** for the `Role` trait and
  the `ClientRole` the access rule takes. It adds base64, libc and tracing
  to a client's dependency tree.
- **The event feed admits subscribers through the node's own client
  check.** The feed used to keep a copy of the client listener's rule; it
  now calls the listener's check itself *(sequencer)*, so the two cannot
  drift. Who may subscribe is unchanged: any client role, never
  `replication`.
- **The FIX gateway logs a session out when its node sends a frame
  length over the protocol's limit.** Such a length leaves no frame
  boundary to resume from; the gateway used to keep buffering towards a
  frame that could never arrive, leaving the FIX session silent.

### Removed

- **`Request::requires_operator` and `Request::is_fund_management`.**
  Match on `Request::category` instead, or ask
  `request.category().admits(role)`.

### Fixed

- **The LAN benchmark suite could pass a run on a degraded cluster.** On
  a replicated transport it now waits for every replica to be connected
  and on the live stream before starting load, and afterwards checks the
  primary's health samples: a replica evicted, missing or catching up
  during a run marks it degraded (`cluster.degraded` in its JSON) and
  fails the suite once every workload has run. A dual-replica run used to
  report a clean pass while one replica was evicted into a catch-up loop
  and the primary served journal reads against its own writes, which
  showed up only as a few percent of throughput and a wider tail.
- **The FIX gateway could hold an execution report back.** When one
  receive from the node carried a heartbeat, a batch end or a report the
  session had nothing to forward for, ahead of other replies, the gateway
  stopped there, and the replies behind it waited for the node's next
  write: up to a heartbeat interval on a quiet connection. Every reply is
  now forwarded as soon as it arrives.
- **`journal-verify` follows the sequencer's new recovery rule**
  *(sequencer)*: it reports a torn final write by its byte range instead
  of as a sequence gap, which is now always an error, and reads each
  archived segment under the stricter archive rule.

## [0.18.0] - 2026-09-28

This release adopts Melin 0.18.0. The [0.18.0 section of its
changelog](https://github.com/melin-engine/melin/blob/main/CHANGELOG.md#0180---2026-09-27)
lists further fixes in the node runtime that apply here as they are; the
entries below cover what changes for this product. One entry there does not
apply: `--max-orders-per-account`, `--max-orders-per-second` and
`--max-orders-burst` leave the sequencer's flags, but the exchange node
declares them itself, with the same names, defaults and behavior.

This release carries no state over from 0.17.0. The journal format changes
(see below) and a node refuses a journal written by an earlier release, so a
node upgrades onto a fresh journal and is re-provisioned through the admin
client. The snapshot repair that 0.17.0 asked for is moot on this path: a
snapshot from an earlier release is never read.

### Changed

- **Duplicate requests are refused by the engine, on every path.** The
  node runtime no longer keeps the per-key request-sequence gate
  *(sequencer)*; the sequence a client stamps on each request now travels
  inside the journaled event, and the engine refuses a repeat itself,
  before applying anything. Clients see the same `DuplicateRequest`
  rejection as before, from the same request sequence in the same frame.
  What changes is where the verdict is reached: in the engine, on every
  path an event takes — live, on a journal replay, on a replica, and in
  the copy of the engine that snapshots are written from. That copy used
  to apply what the primary had refused, so a retried request could land
  twice in a snapshot; it cannot any more. One consequence: a refused
  duplicate is still an event the node clocks, so scheduled work due at
  its timestamp — an order expiry, say — fires on it as on any other
  event, where it used to wait for the next accepted one.
- **Journal format 15** *(sequencer)*. Entries no longer carry a
  runtime-level request sequence, which now lives in the event. A node
  refuses a format-14 journal.
- **Replication protocol 5** *(sequencer)*. A primary and a replica on
  different releases refuse each other at the handshake; upgrade a cluster
  together.
- **The authentication handshake frame loses its sequence prefix**
  *(sequencer)*. A `ChallengeResponse` is now `[tag][signature][public
  key]`. Every client shipped here authenticates through the sequencer's
  client and follows; a client built against an earlier release fails the
  handshake and has its key refused.
- **Exchange messages travel under the node's frame tag.** Every frame is
  now `[length][tag][body]`, and the tag is the node's alone
  *(sequencer)*: requests and exchange responses travel under tag `0x09`,
  and every other tag is one of the node's own frames — the handshake,
  heartbeats, `BatchEnd`, `ServerBusy`, `EngineError`. The message kind
  that used to be the tag opens the body instead, with unchanged values.
  A request is now `[length][0x09][kind][seq][payload]` (it was
  `[length][seq][kind][payload]`) and an exchange response
  `[length][0x09][kind][payload]` (it was `[length][kind][payload]`).
  Every client shipped here follows. A client built against an earlier
  release must not be pointed at this one. Most of its requests are
  dropped or refused as malformed: the node logs each at `debug!` and
  keeps the connection, so the client sees only its own read timeouts.
  But the node reads the low byte of its `seq` as the tag, so a request
  whose `seq` ends in `0x09` is taken as an exchange message and can
  decode as a different request, with a sequence that locks the key out
  of later ones. The client reads every exchange response as a protocol
  error.
- **The node reads and writes the protocol's framing** *(sequencer)*. A
  client frame under any tag but `0x09` after the handshake is dropped at
  `debug!` before the exchange sees it, like any other malformed request.
  The node writes the length and the tag around every response body the
  exchange encodes.
- **A query cannot change engine state** *(sequencer)*. The stats,
  position and request-sequence queries are answered from a read-only
  view of the engine, and no longer advance its clock, so a query cannot
  fire scheduled work — an order expiry, say — that a journal replay or
  a replica would then not fire. The counters a stats query reports are
  the node's own, read when the query is answered.
- **Some node log lines and metric descriptions are reworded**
  *(sequencer)*. No metric, flag or health-endpoint field is renamed, but
  an alert that matches on message text needs updating: `all replicas
  disconnected — trading halted` is now `all replicas disconnected —
  halted, refusing client writes`, and `raft core stopped — control plane
  down, trading unaffected` now ends `sequencing unaffected`.
- **A replication key can no longer connect as a client.** It authorizes
  streaming between nodes and nothing else. The trading port refuses it
  during the handshake *(sequencer)*, and so does the event feed
  (`--event-bind`), which used to admit any listed key and stream every
  execution to it. A client or subscriber that used a replication key
  needs a key of its own, under a client role.
- **An `authorized_keys` file that lists a key twice no longer loads**
  *(sequencer)*. The last line used to win silently. The node refuses to
  start and names the line, so remove the duplicate before upgrading.
- **Rust dependents:** `RequestDecoder::decode` takes `(body,
  permission)` and `ResponseEncoder` returns the length of the body it
  wrote, both as the sequencer now asks *(sequencer)*. The codec's
  unsuffixed functions work on whole frames: `encode_request` and
  `encode_response` write the length and the tag, and `decode_request`
  and `decode_response` take a frame after its length prefix and refuse
  one under any tag but `0x09`. Their `_body` forms work on the body
  alone: `encode_request_body`, `decode_request_body`,
  `encode_response_body` and `decode_response_body`. A reply that
  `melin_client::classify` returns is a body, so decode it with
  `decode_response_body`. `codec::app_frame_body` strips the tag from a
  frame, and `codec::MAX_REQUEST_BODY` and `MAX_RESPONSE_BODY` are the
  widest body of each, checked against the node runtime's bounds at
  compile time.
  `ServerApp::apply` returns nothing and `ServerApp::query` answers the
  queries, from a `QueryCtx` that carries the node counters `ApplyCtx`
  used to *(sequencer)*.
- **Rust dependents:** the sequencer's event is now `TradingRequest`, a
  `TradingEvent` with its `request_seq`, and `TradingEvent` no longer
  implements `AppEvent` (its codec is inherent). Journal readers and
  writers, `InputSlot` and `StartupEvents` are typed on `TradingRequest`;
  an event the node journals itself is `TradingRequest::internal(event)`.
  `Application::check_request_seq` is gone *(sequencer)*: `ServerApp::apply`
  runs `Exchange::check_request_seq` itself, and `build_reject` no longer
  sees `DuplicateRequest`. `melin_journal`'s `encode`, `decode`,
  `batch_append_with_ts` and `JournalEntry` lose their `request_seq`
  *(sequencer)*.
- **Rust dependents:** `ServerConfig` no longer has `max_orders_per_account`,
  `max_orders_per_second` or `max_orders_burst` *(sequencer)*. They live on
  `StartupConfig` alone, which now derives `clap::Args` (flatten it into a
  command line) and `Default` (the flags' defaults). `melin_app::EncodeReport`
  is removed *(sequencer)*.

### Fixed

- **A snapshot with bytes after the end of the exchange state is
  refused.** Extra bytes mean it was written to a layout this release does
  not know, so the state it would restore is not the one saved. A node
  refuses to start from it, as from any corrupt snapshot, and the shadow
  stage's copy of the engine fails the same way.

## [0.17.0] - 2026-09-22

This release adopts Melin 0.17.0. The [0.17.0 section of its
changelog](https://github.com/melin-engine/melin/blob/main/CHANGELOG.md#0170---2026-09-22)
lists further fixes in the node runtime that apply here as they are; the
entries below cover what changes for this product. One of them needs an
operator action: a snapshot written by an earlier release may hold the
effect of a request that was refused as a duplicate. The snapshot format
bump below already has every node refuse such a snapshot, so the upgrade
starts by moving the snapshot aside and rebuilding from the journal, which
repairs this — a replica that was bootstrapped by snapshot transfer, and so
has no journal from sequence 1, is re-bootstrapped from a node that has.

### Changed

- **A halted node refuses a write before journaling it** *(sequencer)*. A
  primary that has lost its last replica rejects state-mutating requests with
  `ReplicaDisconnected`, as before, but the request is now turned away as it is
  read, so it never reaches the journal. Previously the rejection was decided
  after the journal had recorded the write, and a later replay — on restart, on
  a promoted replica, or on a replica catching up — applied what the client was
  told had failed. A refused request also consumes nothing, so a client may
  resend it under the same request sequence once trading resumes.
- **A superseded node closes client connections instead of rejecting**
  *(sequencer)*. A node fenced by a newer primary is stopping; clients
  reconnect and land on the new primary, as they would after a crash.
- **Documented that a halted node answers no query** *(sequencer)*. This is
  long-standing behavior, not a change in this release: `QueryStats`, position
  and request-sequence queries get no reply until the halt clears, under every
  ack policy, and connecting a client to a halted node blocks for the same
  reason. Monitor a halted node through the health endpoint. See "Halt on
  Replica Disconnect" in `docs/operations.md`.
- **The per-account limits are journaled.** `--max-orders-per-account`,
  `--max-orders-per-second` and `--max-orders-burst` used to be applied by
  every node from its own flags, so nodes started with different values
  enforced different limits and could diverge. Now a node records its values
  in the journal each time it becomes primary, and every node enforces the
  recorded ones: a replica follows the primary's limits, and its own flags
  take effect only once it is promoted. Changing a limit takes a primary
  restart or a failover. See "Per-account limits" in `docs/operations.md`.
- **A node starts with no instrument and no account.** The genesis seed —
  `--instruments` placeholder instruments and `--accounts` accounts funded
  out of nothing — was a development fixture that every build emitted, so
  a production node minted balances on its first start and kept them in
  the journal forever. It is now behind the `synthetic-seed` build
  feature, off by default. Register instruments and provision accounts
  through the admin client instead. `--accounts` and `--instruments` keep
  sizing the node either way. Benches, smoke tests and the demo scripts
  build with the feature; a node that does logs a warning when it seeds.
  See "Starting empty" in `docs/operations.md`.
- **Snapshot format v19** carries the per-account limits. A node refuses to
  start from a snapshot written by an earlier release.
- **Replicas pre-allocate their memory before streaming** *(sequencer)*.
  `--accounts` and `--instruments` now size a replica too, before it applies
  its first event, instead of the replica growing its collections on the
  primary's acknowledgement path. Expect a replica's resident memory to match
  its primary's from startup.
- **Every engine a node builds is production-sized from the start.** A node
  used to size its collections after replaying its journal, which left a
  restarted node running on whatever the replay had grown and paying the
  growth on the matching thread. The engine is now built at production
  capacity before the first event, and a snapshot restore rebuilds and
  pre-faults it the same way — including the shadow copy that writes
  snapshots. Expect roughly 150 MB more resident memory per node for that
  copy, and about a tenth of a second more startup per restore.
  `--accounts` and `--instruments` size the balance map on every node and
  every start, a journal replay included *(sequencer)*, and `--accounts`
  now also sizes the per-account maps for a deployment past a million
  accounts. A node restored from a snapshot rebuilds its balance map to
  those counts at startup, which takes a few seconds and twice the map's
  memory while it runs.
- **Rust dependents:** `AppFactory` is gone *(sequencer)*. The server is
  started with `StartupConfig` (which builds the startup events and the
  sizing). `ServerApp` implements `Default` as an empty, production-sized,
  pre-faulted engine, and its `restore` produces the same shape; its
  `prefault` reserves only what `--accounts` and `--instruments` size.
  `Exchange::prefault_seed` is gone: `with_capacity` and a snapshot restore
  reserve production capacity themselves, and
  `Exchange::reserve_for_accounts` sizes the balance map and the
  per-account maps from the counts. `ServerApp::new` is
  gone: wrap an `Exchange` for a small one. `TradingEvent` gains
  `SetAccountLimits`. `StartupConfig::startup_events` seeds only under
  `synthetic-seed`; a dependent that needs the seed regardless calls
  `synthetic_startup_events`.

### Fixed

- **Resting orders are no longer lost when a primary restarts or a replica is
  promoted.** Pre-allocating memory at startup cleared the order books'
  lookup indexes. It ran after the book had been rebuilt from the journal, so
  every order resting at the time of a restart or failover stayed on the book
  but could no longer be cancelled or amended. A cancel got an empty reply,
  and the order id stayed blocked (`DuplicateOrderId`). Affects 0.15.0 and
  0.16.0.

### Added

- **`melin_writes_refused_total` on `/metrics`** *(sequencer)*, counting client
  writes turned away while the node was halted. A refused write is never
  journaled, so this counter is its only trace on the node.

### Removed

- **The `Superseded` reject reason**, and wire code 21 with it. Nothing produces
  it any more (see above), so the code is now rejected as invalid on decode and
  stays reserved — clients that map it should drop that arm. Rust dependents
  matching on `RejectReason` drop the variant.

## [0.16.0] - 2026-09-14

### Changed

- **Every binary is renamed with the `melin-ec-` prefix**: `melin-ec-server`,
  `melin-ec-admin`, `melin-ec-keygen`, `melin-ec-promote`, `melin-ec-tui`,
  `melin-ec-tui-fix-client`, `melin-ec-oe-gateway`, `melin-ec-md-gateway`,
  `melin-ec-bench`, `melin-ec-plot` and `melin-ec-replication-bench`. Update
  service units, deployment scripts and anything that matches process names.
  The Docker image ships the new names.
- **Log targets follow the rename**: `RUST_LOG=melin_server=debug` is now
  `RUST_LOG=melin_ec_server=debug`, and the matching engine's target is
  `melin_ec`.
- **Every crate is renamed with the `melin-ec-` prefix**, so exchange crates can
  no longer collide with the sequencer's on crates.io. The matching engine
  `melin-exchange-core` is `melin-ec`; `melin-types`, `melin-protocol`,
  `melin-trading`, `melin-market-data`, `melin-gateway-core`, `melin-client`,
  `melin-server` and the binary crates take the prefix, and library paths
  follow (`melin_ec::`, `melin_ec_protocol::`, `melin_ec_client::`, …). The
  crates.io name `melin-client` now belongs to the sequencer: its 0.15.0 is the
  old exchange client, and 0.16.0 onward is a different crate. Depend on
  `melin-ec-client` instead.
- **`--cores` takes named entries** *(sequencer)*, e.g.
  `--cores journal-seq=1,matching=2,response=3,reader=4,...`, in any order.
  `journal-disk` and `journal-prep` are required. Each entry may carry a wait
  policy: a bare core (or `7s`) busy-spins and owns the core, `7y` spins
  briefly then yields and may share it. A node refuses to start when a
  busy-spinning thread shares its core, and warns at boot when a mandatory
  thread has no core. The benches' `--cores` and `--pipeline-cores` use the
  same syntax. See the operations guide.
- **The journal's sequencing thread is named `journal-seq`** *(sequencer)*,
  which is what process listings and CPU-pinning audits now show.
- **Replicas serve the health endpoint** *(sequencer)*, with or without
  election. A primary and a replica on one host need distinct `--health-bind`
  addresses.
- **`--dpdk-eal-args` requires the joined form** *(sequencer)*
  (`--dpdk-eal-args="-l 1 ..."`).
- **The sequencer is upgraded to 0.16.** Journal, snapshot and replication
  formats are unchanged, and so is the client wire format.

### Added

- **`--journal-staging-mode <zero-fill|allocate>`** *(sequencer)* chooses how
  the next journal segment is staged. `zero-fill` stays the default; consider
  `allocate` on network-attached volumes. A warning now fires when the journal
  extends past its pre-written region.
- **Signing keys may be PKCS#8 PEM** as written by
  `openssl genpkey -algorithm ed25519`, as well as the 32-byte raw seed,
  everywhere a key file is read: the admin tool, the TUI, the gateways, the
  bench and market-data.

### Removed

- **`--yield-idle`** *(sequencer)*. Suffix every pinned `--cores` entry with
  `y` instead.
- **The transport's frames are gone from `melin-ec-protocol`**: handshake,
  heartbeat, batch-end, busy and engine-error variants. Readers classify those
  through the sequencer's `melin-client`, and only application responses reach
  the exchange codec. Source-breaking for Rust dependents only.

### Fixed

- The exchange client reports an engine error as `ClientError::EngineError`
  once its batch has ended and keeps the connection usable, so the admin tool
  and TUI keep serving after one.
- A FIX order-entry session whose node reports busy during request-sequence
  sync stays parked instead of closing.
- An unpinned server thread runs on the process's own CPU set *(sequencer)*
  instead of inheriting an isolated core from the thread that started it.

[Unreleased]: https://github.com/melin-engine/exchange-core/compare/v0.21.0...HEAD
[0.21.0]: https://github.com/melin-engine/exchange-core/releases/tag/v0.21.0
[0.19.0]: https://github.com/melin-engine/exchange-core/releases/tag/v0.19.0
[0.18.0]: https://github.com/melin-engine/exchange-core/releases/tag/v0.18.0
[0.17.0]: https://github.com/melin-engine/exchange-core/releases/tag/v0.17.0
[0.16.0]: https://github.com/melin-engine/exchange-core/releases/tag/v0.16.0
