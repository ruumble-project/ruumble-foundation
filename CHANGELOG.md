# Changelog

Notable changes to Ruumble Foundation, the clustered voice server under Ruumble. Versions follow
[Semantic Versioning](https://semver.org/); a release is a tag `v<version>` on `main`, published by
`.github/workflows/release.yml` (image `ghcr.io/ruumble-project/ruumble-foundation`).

## [0.1.1] - 2026-12-18

- **A kept certificate:** a node with `-data` but without `-cert` and `-key` makes a self-signed certificate once and
  keeps it in `<data>/tls/`, so Mumble clients accept it once instead of after every restart.
- **Imports from Murmur in order:** `-import-murmur` and `-import-textures` given together run one after the other,
  so the avatars find the users they belong to; before, the avatars could be skipped.

## [0.1.0] - 2026-12-18

The first release. It runs the production building of the TSO BSS since 2026-12-13, as a cluster of three nodes since
2026-12-18.

- **Mumble server:** Mumble 1.5 and 1.6 clients connect as to Murmur: channels, ACLs and groups, registered users,
  bans, server password, text messages, voice over UDP and the TCP tunnel, avatars (Mumble's own rules, written down
  under the clean-room rule in the site office's `spec/rules/`).
- **Cluster:** any number of nodes (two with clients and an arbiter is the usual setup) joined by a QUIC interconnect
  with pinned node keys; Raft keeps one stored state on every node; voice reaches people on any node; a node without
  a majority closes its client port, and a node stopped with SIGTERM drains first.
- **For the Ruumble service:** the foundation API on a Unix socket (live state, statuses, equipment, task board,
  board with files, building settings, keys of paired browsers, avatars), files moving between nodes.
- **Taking over a Murmur 1.5 server:** `murmur-check`, `murmur-tls`, `-import-murmur`, `-import-textures`; `-seed`
  moves a single node's store into a new cluster.
