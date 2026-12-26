# OpenCode fork release

Immediately after the `publish-release` job in
`.github/workflows/fork-server.yml#jobs` publishes a numbered release from
`internetisalie-v2`, open the OpenChamber pin PR. The release pair is ready for
stack qualification once the corresponding OpenChamber release bundles that
exact OpenCode CLI.

1. Confirm the new tag is the newest published stable numbered OpenCode fork
   release (`v2.X.Y-internetisalie.N`, with a positive `N` and no PoC suffix).
   Confirm the same tag on `ghcr.io/internetisalie/opencode-stable`. Download
   `opencode-linux-x64-baseline` (GNU/Linux x64) and `SHA256SUMS` for that tag
   from [OpenCode releases](https://github.com/internetisalie/opencode/releases).
   Run `sha256sum --check --strict SHA256SUMS` in the download directory and
   require an `OK` result for that binary before using its SHA-256.
2. Open a pin PR against OpenChamber's `v2-fork-trunk`:
   - Set `version` (tag without `v`) and `sha256` in
     `openchamber/packages/electron/package.json#opencodeCli`. Set the same
     values in `OPENCODE_VERSION` and `OPENCODE_SHA256` in `openchamber/Dockerfile`.
   - Set the OpenCode input in `openchamber/flake.nix` to the same tag and run
     `nix flake update opencode` to regenerate `openchamber/flake.lock`. Check
     that the locked revision matches the tag. Review the per-platform
     `node_modules` hashes against `nix/hashes.json#nodeModules` at the new
     OpenCode tag. Refresh any overrides affected by changes to OpenCode's
     `bun.lock`.
3. Wait for normal OpenChamber PR CI, including the fork PR, server image and
   Nix checks. After merge and green trunk CI, recheck the newest stable
   OpenCode tag. Before tagging the merge, run the shared
   `openchamber/scripts/check-fork-release.mjs#checkForkReleaseTag` with the
   proposed OpenChamber tag (`node scripts/check-fork-release.mjs "$tag"` from
   the OpenChamber root). The Linux tarball and server image workflows run
   the same check on the tag. It rejects invalid release tags, nonstable pins
   for stable tags, invalid checksum values and disagreeing pins. Hold the
   release if the pin is stale, the image or GNU binary cannot be verified, or
   the check fails. Correct stale or inconsistent pins through a PR and verify
   again before tagging.
4. Tag the merged OpenChamber commit with its own next stable numbered fork tag
   (`vX.Y.Z-internetisalie.N`, based on the OpenChamber application version).
   After the image and Linux tarball are published, extract the tarball on
   Linux x64. Check that `resources/opencode-cli/opencode --version` reports
   `opencode v` followed by the pinned version and that the binary's SHA-256
   matches the verified OpenCode asset. Hand the release tags, source revisions,
   image references and verified desktop archive URL and SHA-256 to
   [stack tests for release selection and qualification](https://gitea.internetisalie.net/loom/opencode-stack-tests/src/branch/main/docs/release.md).
