# OpenCode fork release

The person cutting the OpenCode release opens the OpenChamber pin PR with
their own GitHub login immediately after the `publish-release` job in
`.github/workflows/fork-server.yml#jobs` publishes the numbered release from
`internetisalie-v2`. Opening the PR completes the OpenCode release step.
Stack qualification requires the published OpenChamber release that bundles
that exact OpenCode CLI.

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
   Nix checks. After merge and green trunk CI, run the shared
   `openchamber/scripts/check-fork-release.mjs#checkForkReleaseTag` from the
   OpenChamber root with Node.js 24.14.0, as in CI. Set `tag` to the proposed
   OpenChamber tag and run:

   ```sh
   node scripts/check-fork-release.mjs "$tag"
   ```

   The Linux tarball and server image workflows run the same check on the tag.
   For a stable OpenChamber tag, it checks that the pins agree, the SHA-256 pin
   is valid, and the pinned OpenCode tag matches the newest published stable
   numbered OpenCode v2 fork release. If it cannot verify that release, it
   fails. Tag only after the check passes. Correct stale or inconsistent pins
   through a PR, or retry the check if verification was unavailable.
4. Tag the merged OpenChamber commit with its own next stable numbered fork tag
   (`vX.Y.Z-internetisalie.N`, based on the OpenChamber application version).
   After the image and Linux tarball are published, extract the tarball on
   Linux x64. Check that `resources/opencode-cli/opencode --version` reports
   `opencode v` followed by the pinned version and that the binary's SHA-256
   matches the verified OpenCode asset. Hand the release tags, source revisions,
   image references and verified desktop archive URL and SHA-256 to
   [stack tests for release selection and qualification](https://gitea.internetisalie.net/loom/opencode-stack-tests/src/branch/main/docs/release.md).
