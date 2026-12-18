# Ruumble Foundation

What the Ruumble building stands on: a clustered voice server in Go that replaces the Mumble core underneath.
It runs on three nodes, speaks Mumble's protocol (clients from Mumble 1.5 on), forwards voice between nodes, and
keeps all stored state replicated through Raft, so a node can fail or be updated without the building going quiet.

What there is so far: nodes that serve Mumble clients with one channel and voice over the TCP tunnel, and the
interconnect between them (ADR-0032): every node shows the users of the others and forwards voice to them, so two
clients on different nodes hear each other. Stored state goes through Raft (ADR-0035): the channel tree, ACLs and groups,
registered users and bans, all managed with Mumble's own dialogs. Permissions follow Mumble's rules as
`spec/rules/mumble-acl.md` in the site office documents them (ADR-0036). Text messages, moving, muting and kicking
others, listening, whisper and shout, temporary channels and user limits work across nodes. Voice goes over UDP with
OCB2-AES128 on the client port, written from `spec/rules/mumble-udp.md` in the site office, and through the TCP tunnel
for clients whose UDP is blocked. The design lives in the site office,
[`ruumble-project/ruumble-site-office`](https://github.com/ruumble-project/ruumble-site-office):

- [ADR-0029](https://github.com/ruumble-project/ruumble-site-office/blob/main/docs/decisions/0029-high-availability.md): high availability, requirements and design
- [ADR-0030](https://github.com/ruumble-project/ruumble-site-office/blob/main/docs/decisions/0030-languages-and-split.md): Go, the split between foundation and service, Protobuf as the spec
- [ADR-0032](https://github.com/ruumble-project/ruumble-site-office/blob/main/docs/decisions/0032-node-interconnect.md): the interconnect between nodes over QUIC
- [ADR-0035](https://github.com/ruumble-project/ruumble-site-office/blob/main/docs/decisions/0035-raft-and-store.md): Raft and the store
- [`spec/protocol/`](https://github.com/ruumble-project/ruumble-site-office/tree/main/spec/protocol): the protocol definitions

| Term | Meaning |
|---|---|
| foundation | this component; binary `foundation` |
| node | one running instance; the foundation runs on three nodes |
| service | the Ruumble service from `ruumble-server`, one per node, talking to its local node |

## Running

```sh
go run ./cmd/foundation -listen :64738         # a node on its own; a throwaway certificate is made at start
go test -race ./...
docker build -t ruumble-foundation .
```

A cluster needs a key per node for the interconnect and a cluster file that lists every node with the pin of its key:

```sh
foundation keygen -cert fsn1.pem -key fsn1.key -name fsn1   # prints the pin
foundation pin fsn1.pem                                     # prints it again
foundation -cluster cluster.json -node 1 -node-cert fsn1.pem -node-key fsn1.key -data /var/lib/ruumble -admins admins.txt
```

```json
{"cluster": "prod", "nodes": [
  {"number": 1, "name": "fsn1", "addr": "10.0.0.1:64739", "pin": "..."},
  {"number": 2, "name": "fsn2", "addr": "10.0.0.2:64739", "pin": "..."},
  {"number": 3, "name": "nbg1", "addr": "10.0.0.3:64739", "pin": "..."}]}
```

The interconnect listens on UDP at the port of the node's own `addr` (or `-mesh-listen`); only the nodes need to
reach it. The node with the lower number dials. Node keys are trusted by their pin, not by a certificate authority,
and `keygen` makes them valid for a hundred years.

A node that sees no majority of the cluster (itself and the peers it is connected to) closes its clients'
connections and takes none until it is back, so a cluster of three needs two nodes up before anyone can connect. A
node marked `"arbiter": true` in the cluster file takes no clients and gets no voice; it only counts towards the
majority, so two nodes that serve clients survive the loss of either.

Every node, an arbiter too, keeps its state in `-data`: the store (`store.db`) and Raft's log and snapshots
(`raft/`). Back the directory up. A new store starts with Mumble's default ACL: everyone may enter, speak, write and
register themselves, registered users may make temporary channels, the root's group `admin` may do everything. The
certificate hashes in the `-admins` file (one per line, as Mumble shows them) have every permission everywhere and
cannot be locked out; use them to set up the ACLs, then manage the building through the groups.

## The foundation API

The Ruumble service talks to its node over ConnectRPC on a Unix socket (ADR-0031), given with `-api`:

```sh
foundation -listen :64738 -data /var/lib/ruumble -api /run/ruumble/foundation.sock
buf curl --http2-prior-knowledge --unix-socket /run/ruumble/foundation.sock --schema proto -d '{}' \
  http://foundation/ruumble.foundation.v1.LiveService/Watch
```

The socket is readable and writable for the owner and the group only: whoever can connect may act for anyone. So
far it serves `LiveService.Watch`, the service's shared stream of the live state: a snapshot with every channel and
everyone on every node with their permissions and statuses, and a new one after every change (ADR-0038); and
`StatusService` (get, set, clear a person's status; the commands go through Raft, the leader forgets people without a
status after 90 days); and `EquipmentService` (rooms' and floors' equipment; setting it needs Mumble's Write on the
channel, which the node checks for the session named as actor; a one-time import of the service's `equipment.json`);
and `TaskBoardService` (the task board: the rules in `internal/taskboard`, checked against the site office's
`spec/rules/taskboard.json`; every change sends a `TaskEvent` on the Watch; the leader clears done requests); `BoardService`, `BlobService` and
`MaintenanceService` (the board with its files and the building settings); and `PairingService` (the keys of paired
browsers by the SHA-256 of their tokens, carried in the snapshot; revoking someone else's key needs Write on the
root; a one-time import of the service's `tokens.json`). In a cluster, every node with clients keeps every file posts
refer to: it fetches what it lacks from a peer over the interconnect (`STREAM_KIND_BLOB`), after every board change,
every 10 minutes and when the service asks for a file it does not hold yet; arbiters hold no files. A node without a majority, or one that is stopping, closes its client port, so Mumble clients are refused at once
and try the next address of the SRV record. SIGTERM stops a node in order: its peers hear it is draining, it hands
over the Raft lead if it has it, its clients get the `-drain-notice` text and are sent away, then it ends. The client certificate (`-cert`, `-key`) is looked at every minute and taken again when it was renewed. Without them, a node with `-data` makes a self-signed certificate once and keeps it in `<data>/tls/`. Avatars follow `spec/rules/mumble-textures.md` (ADR-0041): a registered user's is kept in the store, so every node has it, an unregistered user's for the session on its node; `-image-message-length` limits them (default 131072 bytes), and `-import-textures murmur.sqlite` takes a Murmur database's avatars over once.

## Taking over a Murmur server

A Murmur 1.5 database (`murmur.sqlite`) comes over once, into a fresh cluster (ADR-0037):

```sh
foundation murmur-check murmur.sqlite                     # what would come over and what not, writing nothing
foundation murmur-tls murmur.sqlite cert.pem key.pem      # the certificate clients already accepted
foundation -cluster cluster.json -node 1 -cert cert.pem -key key.pem ... -import-murmur murmur.sqlite
```

Channels and users keep their ids. Left out, and listed by `murmur-check`: SuperUser, users registered without a
certificate, stored channel listeners, avatars, Murmur's log and settings. Murmur's settings from its ini file that
clients notice have flags: `registerName` is `-name`, `welcometext` is `-welcome`, `defaultchannel` is
`-default-channel`, `users` is `-max-users`, `serverpassword` is `-password-file` (asked only of people who are
not registered, as Murmur does), `bandwidth` stays at Murmur's default of 558000 bit/s.

## Layout

| Path | What |
|---|---|
| `cmd/foundation` | The node binary |
| `internal/voice` | The side Mumble clients talk to: handshake, users, voice forwarding; users and voice of the other nodes |
| `internal/api` | The foundation API for the service: ConnectRPC on a Unix socket |
| `internal/acl` | Mumble's permission evaluation: ACL entries, groups, selectors, written from `spec/rules/mumble-acl.md` |
| `internal/murmur` | Reads a Murmur 1.5 database for the import |
| `internal/store` | The state the Raft log is applied to: SQLite, one transaction per entry with its index, snapshots |
| `internal/consensus` | Raft (hashicorp/raft) over streams of the interconnect, commands taken on any node and appended by the leader; `Local` for a node on its own |
| `internal/mesh` | The interconnect: QUIC between nodes, pinned node keys, live state on a control stream, voice and pings as datagrams |
| `internal/wire` | Framing of Mumble's control channel |
| `internal/certs` | TLS certificate, or a throwaway one |
| `proto/` | Copies of the protocol definitions from the site office's `spec/protocol/`, never edited here; and `ruumble/store/v1/`, the foundation's own log entries |
| `gen/` | Go code generated from `proto/` by `buf generate`, committed |

## Releases

A release is a tag `v<version>` on `main` matching the newest section of `CHANGELOG.md`; pushing it runs
`.github/workflows/release.yml`, which builds `ghcr.io/ruumble-project/ruumble-foundation` (linux/amd64 and
linux/arm64, tags `<version>`, `<major>.<minor>`, `latest`) and creates the GitHub release. `foundation version`
prints the version of a binary.
