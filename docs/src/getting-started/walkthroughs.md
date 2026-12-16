# Before you try a walkthrough

The chapters of this book end in walkthroughs you can run on your own machine. Those that call a
language model use the bundled stub model server, so no provider key is needed.

Every walkthrough runs from the root of a checkout of this repository. It needs:

- Docker with Compose v2, plus `curl`, `python3`, `sha256sum` and GNU `base64` (on macOS, use
  `base64 -i <file>` wherever a walkthrough says `base64 -w0 <file>`);
- an engine image and the `sutra` CLI, both from the same release.

The compose files default to the published `ghcr.io/startr-trade/sutra:0.9.1` image, and
[Installation](installation.md) installs the CLI. To run a walkthrough against
your own checkout instead, build both from it:

```bash
make image                                        # builds sutra-rust-engine:dev
(cd rust && cargo build --profile release-it -p sutra-cli)
export PATH="$PWD/rust/target/release-it:$PATH"   # the sutra CLI you just built
export SUTRA_ENGINE_IMAGE=sutra-rust-engine:dev   # every example's compose file reads this
```

Each example's compose file names its own Compose project (`sutra-ai-advanced`,
`sutra-media-recordings`, `sutra-capacity-pools`, `sutra-review-loop`) and publishes the engine
on a dynamic loopback port, so the stacks never collide with each other or with anything you
already run. Each walkthrough ends by removing its own stack with `docker compose -p <project>
down -v`.

The output shown in each walkthrough was copied from a real run against the stub. Instance ids,
timestamps and audio bytes differ on every run.
