# Upgrading

One page per release line that asks something of you, newest first. Read every page between the
version you run and the one you move to, oldest first, and work through its checks before the
engine is replaced.

| Moving to | Read | In short |
|---|---|---|
| 0.9 | [Upgrading to 0.9](upgrading-0-9.md) | A process is audited only when it declares `<q:audit>`; audit is kept in a store of its own, with its own migrations. 0.9.4 changes how some flows run and has steps of its own. |
| 0.8 | [Upgrading to 0.8.0](upgrading-0-8-0.md) | Backward compatible. The first engine image since 0.6.25, so it also brings what 0.7.0 added. |
| 0.7 | [Upgrading to 0.7.0](upgrading-0-7-0.md) | Backward compatible. 0.7.0 published its CLI and crates but no engine image. |
| a later 0.6 | [Upgrading within 0.6](upgrading-0-6.md) | Per-release checks from 0.6.7 to 0.6.25. |

Three things hold for every upgrade:

- **Migrations run at boot.** The engine applies its own schema migrations when it starts; a page
  names the ones its release adds.
- **Use a CLI and an engine of the same release.** The CLI seals a package for the engine it was
  built with.
- **Patch releases** within a line (0.9.1, 0.8.5) need no steps unless their
  [release notes](https://github.com/startr-trade/sutra/releases) say so.

To replace a running deployment's version rather than the engine, see
[Upgrading a deployment in place](../building/upgrading-in-place.md).
