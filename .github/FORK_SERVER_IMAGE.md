# Internetisalie OpenCode v2 server image

The `fork server` workflow runs for pull requests targeting `internetisalie-v2`, pushes to that branch, and tags matching `v2.*-internetisalie.*`. Manual runs validate and build but do not publish.

The Linux job checks the server packages and builds the GNU `linux-x64-baseline`
CLI once, with embedded ripgrep and `--skip-web-ui`. OpenChamber supplies the UI.
The `debian:trixie-slim` image provides glibc, Bash, Git, and a standalone `rg`
for shell commands. It starts `opencode serve` on port 4096.

Every run, including pull requests and manual builds, stages that CLI as
`opencode-linux-x64-baseline` and checks its version against the tag without `v`
or, for non-tag runs, `<CLI version>-internetisalie.<12-character commit>`.
The job copies `/usr/local/bin/opencode` out of the smoke image, prints both
SHA-256 hashes, and fails if the files differ byte for byte.

Only successful pushes to the fork publish `ghcr.io/internetisalie/opencode-stable`:

- An `internetisalie-v2` branch push writes `:internetisalie-v2` and `:sha-<12-character commit>` tags.
- A matching release tag writes `:<release tag>` and the same commit tag.

Only release-tag pushes publish a GitHub release. After the image publishes,
the release job verifies `SHA256SUMS` and attaches it alongside the staged
`opencode-linux-x64-baseline`. OpenChamber pins that same binary for the Linux
x64 desktop.

All tags can be moved, including commit and release tags. Pin `ghcr.io/internetisalie/opencode-stable@sha256:<digest>` to select the exact published image.

Pull requests and manual runs do not receive package write permission. The image is currently `linux/amd64` only. To support ARM workers, add a separate `linux-arm64` binary build and a multi-platform Docker image after validating that target.

The fork bypasses upstream's broad Windows test matrix and issue-compliance automation. `fork server` is the Linux server gate for this branch; upstream's `check` workflow does not target `internetisalie-v2`.
