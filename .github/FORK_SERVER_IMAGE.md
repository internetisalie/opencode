# Internetisalie OpenCode v2 server image

The `fork server` workflow runs for pull requests targeting `internetisalie-v2`, pushes to that branch, and tags matching `v2.*-internetisalie.*`. Manual runs validate and build but do not publish.

The Linux job checks the server packages and builds `linux-x64-baseline`, the
same GNU target used by the Linux x64 desktop, with `--skip-web-ui` and
`--skip-ripgrep`. OpenChamber supplies the UI. The `debian:trixie-slim` image
provides glibc, Bash, Git, and ripgrep (`rg`). The published image uses the same
binary as the smoke check, listens on port 4096, and starts `opencode serve`.

Only successful pushes to the fork publish `ghcr.io/internetisalie/opencode-stable`:

- An `internetisalie-v2` branch push writes `:internetisalie-v2` and `:sha-<12-character commit>` tags.
- A matching release tag writes `:<release tag>` and the same commit tag.

On a release-tag push, the workflow also builds `linux-x64-baseline` for GNU/Linux hosts,
with `--skip-web-ui` and embedded ripgrep. After the image publishes, the GitHub release
attaches `opencode-linux-x64-baseline` and `SHA256SUMS`.

All tags can be moved, including commit and release tags. Pin `ghcr.io/internetisalie/opencode-stable@sha256:<digest>` to select the exact published image.

Pull requests and manual runs do not receive package write permission. The image is currently `linux/amd64` only. To support ARM workers, add a separate `linux-arm64` binary build and a multi-platform Docker image after validating that target.

The fork bypasses upstream's broad Windows test matrix and issue-compliance automation. `fork server` is the Linux server gate for this branch; upstream's `check` workflow does not target `internetisalie-v2`.
