# Runtime packages

The host pins the SHA-256 of the archive and executable, then checks the
[RPC handshake](rpc.md) before handing over a session. The package version
comes from Cargo. The commit identifies the exact source. `contractVersion`
tracks incompatible RPC changes independently of the package version and
the JSON Lines framing version.

## Build on each target

Start from the same clean Git commit on each machine. Use Python 3.9+,
stable Rust with the requested target, the platform C toolchain and Git.
The machine must be able to run the target executable. On Apple Silicon
the x64 check can run under Rosetta. The default output below is ignored
by Git. You can also provide a directory outside the checkout.

```sh
python3 scripts/package_runtime.py build --target aarch64-apple-darwin --out target/dist
python3 scripts/package_runtime.py build --target x86_64-apple-darwin --out target/dist
python3 scripts/package_runtime.py build --target x86_64-unknown-linux-gnu --out target/dist
```

```powershell
python scripts/package_runtime.py build --target x86_64-pc-windows-msvc --out target/dist
```

Run only the commands appropriate to each machine. Cargo uses the lockfile.
After dependencies are cached, set `CARGO_NET_OFFLINE=true` for offline builds.
Each build checks the binary header, starts the executable with a temporary
session, checks `ready.build` against Git and the requested target, and
stops it without a prompt or API credentials. Dirty and unknown builds
are ineligible.

Each ZIP contains the executable, the project license and notices, upstream
attribution, `THIRD-PARTY-NOTICES.txt` and a manifest with the SHA-256 of
each payload. The inventory uses Cargo artifacts for that build, including
build dependencies. For subcrates whose archives omit the
workspace license, `LICENSES/` retains the MIT texts from the matching
[jsonschema](https://github.com/Stranger6667/jsonschema/blob/fbaca1d845dd9a5e74c61c6c87546c6fbe01bc0b/LICENSE)
and [simd](https://github.com/Nugine/simd/blob/d74c030d9dc4f3cae02146d1f497ff62726ef09a/LICENSE)
source commits.
For dual-licensed Apache-2.0 OR BSL-1.0 packages we select Apache-2.0.

## Check a complete set

Collect the four ZIPs in one directory on a clean checkout of the same
commit. Assemble once, then verify the files without rewriting the manifests.

```sh
python3 scripts/package_runtime.py assemble --out target/dist
python3 scripts/package_runtime.py verify --out target/dist
(cd target/dist && shasum -a 256 -c SHA256SUMS)
```

The outer `manifest.json` records the common commit, package version, RPC
contract, targets, archive digests, raw executable digests
(`executableSha256`), and signing-invariant image digests (`codeSha256`).
`executableSha256` verifies downloaded archive contents byte for byte.
`codeSha256` strips platform code signatures and alignment padding added by
signing (Mach-O `__LINKEDIT` / `LC_CODE_SIGNATURE` and PE32+ `CheckSum` /
Certificate Table) so downstream applications can sign bundled executables
with their own certificates while still verifying all executable code and data
before launch. On Linux ELF64, `codeSha256` matches `executableSha256`.
`SHA256SUMS` covers the four ZIPs. Verification checks archive contents and
both manifests without executing binaries from other machines. Hosts must
obtain expected digests from a trusted source and check the extracted binary
before launch. These commands stay local.

## Publish a release

Run the manual cross-platform verification on the commit first, then start
`Package Release Draft` on `main` in GitHub Actions. It runs the commands above
on one machine per target and attaches the four ZIPs, `SHA256SUMS` and
`manifest.json` to a draft release named after the Cargo version. It stops if
that tag already exists. On another branch it only packages.

Nothing is public until the owner publishes the draft, which creates the tag at
the packaged commit. Release executables are not signed with a developer
certificate, so macOS or Windows may block a copy downloaded directly with a
browser; downstream applications can sign the bundled executable with their own
certificate and verify it against `codeSha256`. The Linux executable is built
on Ubuntu 22.04 (glibc 2.35).
