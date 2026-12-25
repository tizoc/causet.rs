# Changelog

Notable changes to this project are recorded here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

No packages have been released. The workspace version `0.0.0` is a
development placeholder; use a pinned source commit until the first release.

## [Unreleased]

### Added

- Component trees with distinct Actions, Effects, Events and Outputs, admission
  guards, and synchronous deterministic scheduling.
- Routed service replies, request identities, timers and event readiness for
  application-owned driver loops.
- Automatic bug discovery through generated simulations, invariant checks,
  failure shrinking and exact reproduction, with transition harnesses,
  virtual time and simulation across multiple nodes.
- Structured observers, execution statistics, reporting pipelines and projections
  of ordered logs, plus an independent pooled-payload crate.
- Facts: a component that implements `Reads` is told, for each Action, what its
  parent's slot computes from the parent's State (`SlotBinding::facts`), and
  takes it by value (`ComponentContext::take_facts`). Observers are told too
  (`Observer::facts`).
- `ActionPort::to_child`: a lowerer or an Event adapter sends an Action straight
  to a child.
- `Store::services_mut`, for a host between root inputs.
- Expressions as log field values in the message derives, and log fields on an
  enum, for every variant that has them.
- Runnable shop, downloads, wallet, P2P and projection examples, with tested guide
  snippets and traces shared across the three ports.

[Unreleased]: https://github.com/tizoc/causet.rs/commits/main/
