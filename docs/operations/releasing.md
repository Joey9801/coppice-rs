# Releasing

A release is one version number for the whole workspace. It covers the
`coppice` binary (server, agent, and CLI in one), the `v<version>` git tag and
GitHub release, and the `coppice-client` crate on crates.io. The number is
`workspace.package.version` in the root `Cargo.toml`. Every crate inherits it,
and `coppice-client` is the only crate that is not `publish = false`.

## Cutting a release

1. In a normal PR, bump `workspace.package.version` and the matching
   `version` on the `coppice-client` entry in `[workspace.dependencies]`.
   Cargo refuses to resolve the workspace if the two disagree. Run
   `cargo update -w` to refresh `Cargo.lock`.
2. After it merges, dispatch the **release** workflow
   ([`release.yml`](../../.github/workflows/release.yml)) on `main`:

   ```sh
   gh workflow run release.yml --ref main
   ```

The workflow refuses to run if the version is already tagged or already on
crates.io. It refuses any branch other than `main`. If it runs, it does the
following, in this order:

| Step | Produces |
|---|---|
| Build | `coppice-v<version>-x86_64-unknown-linux-gnu.tar.gz` (the binary plus [`deploy/`](../../deploy/README.md) packaging) |
| Package | `coppice-client-<version>.crate`, the exact file `cargo publish` uploads |
| GitHub release | the `v<version>` tag on the dispatched commit, a release with generated notes, and both files above, each with a `.sha256` |
| crates.io | `coppice-client <version>` |

crates.io is last because a published version can never be replaced, only
yanked. If that job fails, use **Re-run failed jobs** on the run, and it
publishes against the release that already exists.

## crates.io credentials

No secret is stored in the repository. The publish job uses crates.io
[trusted publishing](https://crates.io/docs/trusted-publishing). crates.io
trusts GitHub Actions OIDC tokens from this repository, from the `release.yml`
workflow, and from the `crates-io` environment.
`rust-lang/crates-io-auth-action` exchanges the job's OIDC token for a
publish token that lasts about 30 minutes.

One-time setup:

1. On crates.io, go to **coppice-client → Settings → Trusted Publishing →
   Add**. Choose GitHub, and enter the repository owner and name, workflow
   `release.yml`, and environment `crates-io`.
2. On GitHub, go to **Settings → Environments → New environment** and create
   `crates-io`. You can add yourself as a required reviewer, so each publish
   waits for an approval click. You can also limit deployment branches to
   `main`.

If you rename the workflow file or the environment, update the crates.io
configuration to match. Otherwise the publish job fails at the token
exchange.
