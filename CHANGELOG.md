# Changelog

All notable changes to `hippius_hub` are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
the project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.8.0] — unreleased

The final release. `huggingface_hub` replaces `hippius_hub`: the Hippius Hub
serves the Hugging Face Hub API, and this package stops working when the
Hippius registry (Harbor) shuts down on 2026-12-15. See "Migrating to huggingface_hub" in
the README.

### Deprecated

- Importing `hippius_hub` emits one `FutureWarning` with the shutdown date and
  the migration steps: set `HF_ENDPOINT` to the Hippius Hub, use a `hip_` key
  as the token, and replace `hippius_hub` imports with `huggingface_hub`. The
  key is, for now, an S3 master token from the console (Object Storage →
  Master Tokens, used as `hip_<access key id>:<secret key>`, revocable there),
  not the console Settings API token; Hub-only keys are coming. It also says to
  delete `~/.cache/hippius/hub/api_token`, where `hippius-hub login
  --hippius-token` saved the console API token, once you stop using the CLI.
- `login()`, `logout()`, `whoami()`, the `hippius_hub._harbor` helpers and the
  `hippius_hub._oci` manifest requests, called from your code, each emit a
  `FutureWarning` saying they stop working on the shutdown date and what to use
  instead. Calls made inside hippius_hub (a plain `hf_hub_download`) do not add
  to the import warning.
- Silence these warnings with the standard warnings filter, set before the
  import: `warnings.filterwarnings("ignore", "hippius_hub", FutureWarning)` or
  `PYTHONWARNINGS=ignore:hippius_hub:FutureWarning`.
- `hippius-hub registry ...` prints the notice as a line on stderr before it
  runs; it is not a warning and the filter does not hide it. It includes the
  docker login with a `hip_` key for once `registry.hippius.com` moves to the
  Hub: `docker login registry.hippius.com -u <anything> --password-stdin`.

### Changed

- `registry provision`, `registry rotate-token`, `registry keys create` and
  `registry keys rotate` print the new secret alone on stdout, once, and every
  other line on stderr. `keys create` no longer prints the API's
  `docker login ... -p '<secret>'` command; all suggested logins read the secret
  from stdin. Scripts that grepped a `Secret:` line out of stdout now read stdout
  whole (`> key.txt`).
- `login()` prints its "Token successfully saved" notice on stderr, so it no
  longer follows the secret on stdout in `provision` / `rotate-token`.
- `registry rotate-token` fetches the registry host before issuing the new
  secret, so a failure there no longer leaves an issued secret unprinted.
- Every CLI error goes to stderr with a nonzero exit, never to stdout: API
  errors of `registry` / `models`, typed `download` / `upload` / `revisions` /
  `diagnose` errors, `login` failures, and the help printed when `registry` or
  `models` is run without a subcommand. The CLI's own `Downloading ...` line
  moves to stderr too. A failed `keys create ... > key.txt`
  leaves key.txt empty instead of holding the error text. Exit codes are
  unchanged. Scripts that read error text from stdout now read stderr.
- Transfer progress lines from the library (`Downloading <file> (parallel)...`,
  `Uploading:` / `Uploaded:` / `Already published`, `Publishing OCI Manifest`,
  `Successfully pushed`, and the retry notices) print on stderr instead of
  stdout, beside the progress bars, for `hf_hub_download` / `upload_folder` /
  `upload_file` callers and the CLI alike. Stdout is left to the caller.

### Added

- `hippius-hub login --password-stdin` reads the registry password from stdin
  (one line, trailing newline dropped), so it stays out of argv and shell history.

## [0.7.2] — 2026-09-07

Pointer and pack formats are unchanged; 0.7.0 clients read 0.7.2 uploads and
vice versa. One client-side behaviour change: `repo_type="dataset"` and
`"space"` are refused by default (see Changed).

### Changed

- Intra-file chunked-v2 packing stores a repeated chunk digest once (first
  new-pack occurrence). Previously a digest appearing twice in one file was
  packed twice. Pointer format is unchanged: both entries point at the same
  pack offset.
- Pack upload single-flights concurrent PUTs of the same pack bytes, and a
  digest this process has already landed is HEADed before it is re-sent, so
  Harbor is not asked twice for identical content.
- Large-file uploads start the empty OCI config blob (`{}`) in parallel with
  the pack wave. It does not depend on pack digests; previously it sat in
  the sequential tail after packs (pointer → config → manifest). The side
  thread is a daemon: Ctrl-C returns immediately, and a config-blob failure
  fails the upload before any manifest PUT.
- `repo_type="dataset"` / `"space"` are refused up front with a
  `NotImplementedError` telling the caller to omit `repo_type`. Those types map
  to shared registry namespaces that customer access keys hold no grants on, so
  every real call 401'd and surfaced as a misleading "repository not found".
  Set `HIPPIUS_EXPERIMENTAL_REPO_TYPES=1` to opt back in (the e2e suite does).
  Cache-side `repo_type` handling is unchanged, and `hf_hub_download` checks
  the local cache before the gate, so cached dataset/space files still resolve
  with `local_files_only`.

### Fixed

- Pack download no longer `Vec::with_capacity` of the registry-declared size.
  The buffer `try_reserve`s arrived bytes (initial cap `min(declared, 64 MiB)`).
  Presigned query strings are stripped from pack error messages. `HIPPIUS_PACK_SIZE`
  is rejected if `pack_size + 16 MiB` would exceed the 1 GiB reader cap.
- Unsupported `--repo-type` values in `revisions` and `registry repos delete`
  print a one-line error and exit 1 instead of a traceback.

### Dependencies

- fastcdc 3.2.1 → 4.0.1 (chunk boundaries verified byte-identical), tokio
  1.53.1, indicatif 0.18.6 and the rest of the rust-runtime group; pytest 9.1.1
  in the smoke suite; GitHub Actions: checkout v7.0.1, setup-python v7.0.0,
  cargo-deny-action v2.1.1, action-gh-release v3.0.2.

## [0.7.0] — 2026-08-11

No API, CLI, or environment-variable changes. Artifacts are byte-identical to
0.6.1 and both versions read each other's uploads (see Compatibility).

### Changed

- **Faster large-file uploads.** Chunks are hashed on a worker pool instead of
  serially, and packs upload while the rest of the file is still being chunked —
  previously nothing was sent until the whole file had been read and hashed.
  Chunk+hash 551 → 762 MiB/s (1.38x); e2e at a throttled 200 MiB/s 13.87 s →
  10.68 s. Against production the gain is smaller since transfer dominates:
  1 GiB 39.5 s → 36.7 s, 200 MiB 55.0 s → 43.4 s.
- **Faster verified downloads.** With `HIPPIUS_VERIFY_HASH` on (default), the
  whole-file digest is now computed as chunks land instead of by re-reading the
  finished file. Same digest and guarantee, no second pass.
- **Progress messages are plain ASCII** — emoji prefixes removed.
- **Errors carry their full cause chain** (`message` + `caused by: ...`), instead
  of a debug dump that dropped the underlying reason.

### Fixed

- `hippius-hub revisions` no longer prints an `httpx` traceback when the registry
  answers `401` — a private repository, or a namespace that does not exist or was
  deleted outright. It now prints one actionable line pointing at
  `hippius-hub login`. A missing or deleted repo *inside* a namespace you can
  already reach reported cleanly in 0.6.1 too; only the namespace-level 401 path
  was broken. Both paths now exit with the documented not-found code `11`
  (`EXIT_REPO_NOT_FOUND` / `RepositoryNotFoundError`). 0.6.1 exited `1` on
  both — deliberately on the 404, incidentally on the 401 via the uncaught
  exception — so a wrapper that tests `$? -eq 1` for a missing repo must be
  updated.
- A crashed hashing task no longer retries. It was treated as transient I/O and
  retried three times, re-downloading up to three ~64 MiB packs before failing.
- Unrecoverable upload sessions report the real cause instead of a fabricated
  `503`. Recovery behaviour (fresh session per retry) is unchanged.
- Malformed `Content-Range` is reported as a bad server response, not a local I/O
  error. Retry behaviour unchanged.
- Invalid chunk digests fail immediately, naming the pack and chunk.

### Security

- `quinn-proto` bumped past **RUSTSEC-2026-0185**. It was never in this crate's
  build graph (no HTTP/3), so shipped wheels were unaffected; this keeps the
  advisory scanner clean.
- `thiserror` bumped to 2.x.

### Internal

- The three largest Rust transfer modules were split into module directories and
  shared transport constants consolidated; verified pure moves.
- Added enforced Rust formatting, `unsafe_code = "forbid"`, upload benchmark
  harnesses, and hourly production smoke tests against the published wheel.

### Compatibility

- **Wire format unchanged.** Verified against production: the same file uploaded
  by 0.6.1 and 0.7.0 produced identical pointer and pack digests, on both a 1 GiB
  chunked-v2 upload and a 200 MiB plain blob. Both directions round-trip
  byte-identically.
- No changes to CLI commands or flags, to any `HIPPIUS_*` variable or its
  default, or to the Python API. Cache layout remains `huggingface_hub`-identical.

## [0.6.1] — 2026-07-16

### Added

- **`hippius-hub registry repos delete <project>/<repo>`** — a CLI command to
  delete a whole repository, mirroring `hf repos delete`. Supports
  `--repo-type`, `--token`, `--missing-ok`, and `-y/--yes`, and prompts for
  confirmation otherwise. Wraps the existing `delete_repo()` (registry admin API),
  which requires `admin`/`push-delete` rights on the project — previously the
  only way to remove a repo was the Python API. Deleting via the console
  artifact endpoint only cleared artifacts and left an empty repo behind; this
  removes the repository itself.

## [0.6.0] — 2026-07-13

### Changed (behavioral default — read before upgrading producers)

- **Chunked-v2 writes are now ON by default** (`HIPPIUS_CHUNKED_WRITE`, was
  opt-in). A large file (≥ `HIPPIUS_CHUNK_THRESHOLD`) uploaded by a 0.6.0 client
  is stored in the chunked-v2 layout. **Consumers must be on ≥ 0.6.0 to read it**
  — an older client (≤ v0.5.1) has no layout guard and silently writes the
  pointer blob as the file. Upgrade readers to ≥ 0.6.0 before pushing large
  files, or set `HIPPIUS_CHUNKED_WRITE=0` to keep the pre-chunking single-blob
  layout. Small files and every pre-existing artifact are unchanged.
- **Whole-file hash verification is now ON by default** (`HIPPIUS_VERIFY_HASH`).
  The plain/Range download path now verifies the downloaded bytes against the
  content-addressed digest before caching them, matching the chunked path (which
  always verified). Set `HIPPIUS_VERIFY_HASH=0` to restore transport-only checks.
- Both boolean gates above now **reject an unrecognized value** (e.g.
  `HIPPIUS_CHUNKED_WRITE=enabled`) with a `ValueError` instead of silently
  falling back to a default — a typo on a layout-changing gate surfaces
  immediately. Accepted spellings: `1`/`true`/`yes`/`on` and `0`/`false`/`no`/`off`.

### Added

- **Resumable plain-blob uploads.** A large file below the chunk threshold now
  streams to the registry in bounded `PATCH` chunks (`HIPPIUS_UPLOAD_CHUNK_SIZE`,
  default 16 MiB); on any transient failure the client `GET`s the registry's
  committed offset and resumes from there, so a mid-upload disconnect costs at most
  one chunk of re-send instead of the whole layer. Falls back to the monolithic
  streaming `PUT` if a registry rejects `PATCH` (405/501); the chunked-v2 pack path
  is unchanged.
- **Chunked-v2 (pack) layout for large files.** Files at or above
  `HIPPIUS_CHUNK_THRESHOLD` (256 MiB) are stored as content-defined chunks
  (FastCDC, ~4 MiB average) packed into ~64 MiB content-addressed *pack* blobs —
  a titled `pointer.v2` layer (mapping each chunk to its pack, offset, and size)
  plus the untitled pack blobs it references, typed with `artifactType` and a
  `com.hippius.layout: chunked-v2` annotation. A re-uploaded slightly-changed
  model references unchanged chunks by range into existing packs and uploads only
  the packs holding new chunks; downloads fetch each pack once and slice its
  chunks to their file offsets. Concurrent pack uploads are bounded across all
  files by a shared cap so folder uploads don't multiply resident memory. Small
  files and every pre-existing artifact are unchanged (one plain blob).
- New Rust extension functions: `chunk_and_hash_native`, `pack_upload_native`,
  `download_packs_native`.
- New env vars: `HIPPIUS_CHUNK_THRESHOLD`, `HIPPIUS_CDC_AVG_SIZE`,
  `HIPPIUS_PACK_SIZE`, `HIPPIUS_MAX_INFLIGHT_PACKS`, `HIPPIUS_BLOB_REUPLOAD_RETRIES`,
  and `HIPPIUS_CHUNKED_WRITE` (default on; set `0` to keep the single-blob layout
  for large files).
- Forward-compatibility guard: a manifest with an unknown `com.hippius.layout`
  is refused with `UnsupportedLayoutError` (new) instead of misread. Malformed
  chunked manifests raise `MalformedManifestError` (new).

### Removed

- The in-cluster staged blob **receiver** (`receiver/` crate,
  `Dockerfile.receiver`, `deploy/receiver/`) and the client multipart upload
  route it fronted (`upload_blob_multipart_native`, `HIPPIUS_RECEIVER_URL`,
  `HIPPIUS_MULTIPART_*`, the `diagnose-upload` CLI and its upload throughput
  probe). Chunking pushes chunks straight to the registry, so the receiver is
  superseded. The download `diagnose` command and its probe are unchanged.

### Changed

- **Uploads no longer carry a fixed 1-hour total-request timeout.** A large
  upload on a slow link was aborted at the 1h mark and — because a timeout is
  retryable — re-streamed from the start up to the retry budget (~4h of dead
  transfer). A dead or stalled peer is now detected by connect-timeout + TCP
  keepalive instead, without ever capping an honest transfer.
- **`HIPPIUS_VERIFY_HASH=1` now raises on a mismatched plain (non-chunked)
  download** (`OSError`, matching huggingface_hub) instead of silently caching
  the content. Previously the computed digest was only used to name the cache
  blob and was never compared to the manifest digest, so the check was a no-op
  on the primary (non-chunked) workload.
- The legacy Range download shares a process-global in-flight cap, so a snapshot
  of many large files opens at most ~32 concurrent registry connections rather
  than `snapshot_workers × 32`.
- `HIPPIUS_READ_TIMEOUT` is now applied to the `diagnose` transfer probe (it was
  accepted and displayed but never enforced).
- Transport retry backoff is now jittered (was a deterministic `2^n · 100ms`), so
  concurrent chunk/pack/upload retries under a registry `429`/`503` no longer
  collide in lockstep.

### Fixed

- **Chunked-v2 upload self-heals a blob the registry silently lost.** When a
  manifest PUT keeps failing `MANIFEST_BLOB_UNKNOWN` after the commit-visibility
  retry budget is spent, the referenced blob is durably gone — a registry-side GC
  reaped an untagged blob, or a commit that returned `2xx` never landed under
  storage pressure — not merely lagging, so re-awaiting it can't help. Both
  `upload_file` and `upload_folder` now re-run the whole upload (re-PUTting every
  referenced blob) up to `HIPPIUS_BLOB_REUPLOAD_RETRIES` (default 2) times before
  surfacing the new typed `ManifestBlobUnknownError`, instead of an opaque
  `HTTPStatusError` they retried in vain.
- **Connection & transport hardening.** A top-to-bottom audit of the Rust data
  plane and Python control plane:
  - Uploads now abort a stalled body write: a peer that completes TCP+TLS then
    stops draining the socket (invisible to the connect timeout and TCP
    keep-alive) is cut by an idle-progress watchdog and retried, instead of
    hanging forever and wedging a whole folder upload. The watchdog covers both
    the whole-file PUT and the chunked-write pack PUT, keys "body fully sent" off
    the stream reaching end-of-input (so a file rewritten mid-upload can't
    false-trip it), and the pack upload-init POST is bounded too.
  - A `206`'s `Content-Range` is validated to cover exactly the requested bytes,
    so a range-aliasing proxy can no longer silently write mis-placed bytes into
    a file cached under the correct-looking digest.
  - A whole-file `200 OK` to a single-chunk small-file download (the range covers
    the entire object) is now accepted as RFC-legal instead of rejected; a
    multi-chunk range-ignored `200` is still refused.
  - Transient control-plane failures (manifest fetch, token fetch — `408`/`429`/
    `5xx` and connection blips) are retried with jittered backoff like the data
    plane, instead of aborting the whole operation on one registry hiccup.
  - Retry backoff jitter no longer collapses to `0` on microsecond-resolution
    clocks (which re-created the lockstep retry storm it exists to prevent).
  - `snapshot_download` and `upload_folder` fail fast — the first error (or
    Ctrl-C) cancels queued transfers instead of draining the whole repo first.
  - `HIPPIUS_CONNECT_TIMEOUT` / `HIPPIUS_READ_TIMEOUT` now reach real transfers,
    not only `diagnose`; setting `HIPPIUS_READ_TIMEOUT` opts real downloads into
    per-read stall detection.
  - `diagnose` bounds DNS resolution and tries every resolved address (a dead
    first IPv6 no longer produces a false-negative), and its token fetch honors
    `--endpoint`.
  - `models list`/`show` no longer crash on a null `format` field; the registry
    whoami/create/delete admin calls use the same 30s timeout as their siblings;
    a wedged `docker login` is bounded to 60s; a folder of only-small files no
    longer builds the chunked-v2 dedup index it never consults.
  - The pack fetch is bounded against an over-sending server; the upload hash
    uses an 8 MiB read buffer (~128× fewer read syscalls); a dead per-download
    `fsync` of the pre-allocation was removed.
- **Connection & transport hardening — follow-up.** The deferred cluster from the
  same audit:
  - Native downloads and uploads are now interruptible by Ctrl-C: a `SIGINT`
    during a long transfer is checked ~10×/s and cancels the in-flight work
    instead of hanging until the transfer finishes.
  - A bearer token that expires mid-operation on a long transfer is refreshed and
    the upload/download retried once, instead of failing on the `401`.
  - Each download body read has a default-on 30s idle timeout (overridable by
    `HIPPIUS_READ_TIMEOUT`), so a peer that dribbles then stalls mid-body is cut
    promptly rather than only after the 5-minute per-chunk total timeout.
  - The single-object upload re-initiates its upload session on every retry, so a
    transient failure no longer re-PUTs a session the failed attempt consumed.
  - The legacy Range downloader bounds its live chunk tasks to a spawn window
    (drain-as-they-land) instead of eager-spawning one task per chunk; the pack
    verify/scatter and pack-body hashing moved off the async runtime onto the
    blocking pool.
- A `206 Partial Content` whose body is shorter — or longer — than the requested
  byte range is now rejected and retried instead of being written as a
  truncated/mis-sized chunk and cached under the correct-looking digest. An
  over-length body is bounded so its surplus cannot corrupt the adjacent chunk.
- `list_repo_refs` (and `HfApi(endpoint=...).list_repo_refs`) minted its auth
  token against the default registry, returning `401` on every custom endpoint;
  it now honors `endpoint=`.
- The upload client now sets a connect-timeout (a stalled handshake was
  previously unbounded).
- `diagnose` no longer hangs indefinitely on a stalled server (read-timeout plus
  a bounded raw connect), and one failed parallel range no longer discards the
  whole report. The size-probe HEAD also gained a request timeout.
- A missing upload-init `Location` header now raises a clear error instead of a
  `TypeError`.
- A non-numeric JWT `exp` claim is rejected instead of poisoning the registry token
  cache with a persistent `TypeError`.
- `HippiusApi` no longer drops the constructor token when a call passes
  `token=None` explicitly.
- An interrupted cache download (`KeyboardInterrupt`/`SystemExit`) no longer
  leaves a temp blob behind.
- A pointer referencing a pack absent from the manifest raises
  `MalformedManifestError` instead of a bare `KeyError`.

## [0.5.0] — 2026-05-27

A consolidation release that lands the 45-finding security/correctness audit
remediation, plus four rounds of post-review hardening (race fixes, supply-chain
gates, clippy enforcement, ~400 LOC of new respx coverage for the console and
registry admin clients).

The version jumps from `0.4.x` to `0.5.0` because this release contains breaking
changes — most are intentional security/correctness fixes, but downstream users
should expect to update calling code. See **Migration** below.

### Breaking changes

#### Critical (silent break — code may keep running but produce wrong results)

- **`download_file_native` (Rust extension) return type: `str` → `Optional[str]`.**
  - Where: `src/lib.rs:88-119` and `src/chunked_downloader.rs:download()`.
  - Was: returned `""` as an in-band sentinel for "verify skipped"; a 64-hex
    digest otherwise.
  - Is: returns `None` for verify-skipped, a 64-hex digest otherwise. The
    sentinel is now in the type, not the value.
  - Migration: callers consuming the function directly must dispatch on
    `is None` instead of equality with `""`. Example:
    ```python
    # Before
    digest = download_file_native(...)
    if digest == "":          # skipped
        digest = fallback_digest
    # After
    digest = download_file_native(...)
    if digest is None:        # skipped
        digest = fallback_digest
    ```
  - The shipped Python wrappers (`hf_hub_download`, `snapshot_download`,
    `_download_to_cache`) are already updated.

- **`auth.resolve_token_value(token)` semantics on `False`: `None` → `False`.**
  - Where: `hippius_hub/auth.py:128-152`.
  - Was: any `False` input was collapsed to `None`.
  - Is: `False` is forwarded verbatim so downstream paths can distinguish
    "no caller preference" (`None`, may consult docker config) from "explicit
    anonymous" (`False`, must NOT consult docker config).
  - Migration: callers comparing the return value with `is None` should treat
    both `None` and `False` as "no value":
    ```python
    value = resolve_token_value(token)
    if value is None or value is False:
        ...
    ```
  - This is what `resolve_auth_header` does internally
    (`hippius_hub/auth.py:165`).

#### Major (visible break)

- **CLI exit codes: `1` everywhere → typed `10`–`18`.**
  - Where: `hippius_hub/cli.py:_format_download_error` and the registry/models
    handlers.
  - New code table:
    | Code | Meaning                               |
    | ---- | ------------------------------------- |
    | `1`  | generic failure (unknown exception)   |
    | `2`  | argparse usage error (unchanged)      |
    | `10` | file not found in repo                |
    | `11` | repository not found                  |
    | `12` | revision not found                    |
    | `13` | local cache miss                      |
    | `14` | access denied (gated/disabled repo)   |
    | `15` | concurrent manifest write (412)       |
    | `16` | registry HTTP error (fallthrough)     |
    | `17` | registry namespace not available      |
    | `18` | malformed `<project>/<repo>` argument |
  - Migration: shell wrappers branching on `$?` should switch from
    `if [ $? -eq 1 ]` (catches everything) to specific codes. Scripts checking
    `-eq 2` for "namespace taken" or "bad repo format" must move to `17` / `18`.

- **`hf_hub_download(..., dry_run=True)` now raises `NotImplementedError`.**
  - Where: `hippius_hub/file_download.py:_handle_ignored_download_kwargs`.
  - Was: kwarg silently ignored; the full download proceeded anyway,
    defeating the caller's intent.
  - Is: raises immediately with a message pointing at `snapshot_download(...)`.
  - Migration: pass `dry_run=True` to `snapshot_download` instead, or drop the
    kwarg from `hf_hub_download` calls.

- **`snapshot_download(..., dry_run=True)` is now a true I/O short-circuit.**
  - Where: `hippius_hub/_snapshot_download.py`.
  - Was: still fetched the manifest (network round-trip) and applied
    `allow_patterns` / `ignore_patterns` filters against it before returning
    the snapshot directory.
  - Is: returns the snapshot directory path BEFORE any HTTP call (no token
    service, no manifest GET). `allow_patterns` / `ignore_patterns` are NOT
    applied under `dry_run`.
  - Migration: callers that need the would-be-downloaded filename list should
    invoke `snapshot_download` twice — once with `dry_run=True` to get the
    target directory, once without to enumerate files.

- **Concurrent manifest PUTs raise `ConcurrentManifestUpdateError` (HTTP 412).**
  - Where: `hippius_hub/file_upload.py:_put_manifest`,
    `hippius_hub/errors.py:ConcurrentManifestUpdateError` (new).
  - Was: silent last-writer-wins. Two writers racing on the same
    `repo_id:revision` would both succeed; the second silently dropped the
    first's layer.
  - Is: writers send `If-Match: <prior-manifest-digest>` on every PUT. A
    racing writer that advanced the manifest first causes the second's PUT to
    return 412, which surfaces as `ConcurrentManifestUpdateError` (a subclass
    of `HfHubHTTPError`, so existing `except HfHubHTTPError:` handlers still
    catch it).
  - Migration: callers can either accept the existing `HfHubHTTPError` catch,
    or specifically catch `ConcurrentManifestUpdateError` for retry-with-merge
    logic.

- **`hippius_hub._oci.fetch_manifest` return type: `Optional[dict]` →
  `Optional[ManifestResult]`.**
  - Where: `hippius_hub/_oci.py`.
  - Migration: callers must use `result.manifest` to access the dict body
    and `result.digest` for the `Docker-Content-Digest` header. The module
    is underscore-private; only internal callers should be affected.

- **`requires-python` bumped `>=3.8` → `>=3.10`.**
  - Where: `pyproject.toml`.
  - Driven by the `huggingface_hub>=1.0,<2.0` dependency floor. Users on 3.8
    or 3.9 must upgrade their interpreter.

- **`pyo3` `0.20` → `0.22`.**
  - Where: `Cargo.toml`.
  - Affects Rust crate consumers of `hippius_core` (not Python wheel users,
    which are insulated by the abi3 contract). The migration is the standard
    pyo3 0.22 `Bound<'_, T>` API — see pyo3's own changelog.

- **`reqwest` `0.11` → `0.12`.**
  - Where: `Cargo.toml`.
  - Closes RUSTSEC-2026-0104 (rustls-webpki CRL panic, transitively via
    reqwest 0.11's older rustls). Affects Rust crate consumers that read
    hippius_core's re-exported types.

#### Minor (edge-case-only)

- **`_create_symlink` cache materialization now emits `UserWarning` on each
  fallback step** (symlink failed → hardlink failed → copy). The final
  on-disk state is unchanged when at least one method succeeds; users with
  `-W error` filters will see exceptions where they previously got working
  copies. Pinned by `tests/test_create_symlink_warns.py`.

- **`auth.login` and `console.save_api_token` now write tokens via an atomic
  rename pattern** (`tempfile.mkstemp` + `os.fchmod(0o600)` + `os.replace`)
  instead of write-then-chmod. The on-disk format is unchanged, but the
  inode changes on every save — anyone monitoring the token file via
  `inotify`/`fsevents` sees one rename event instead of an open-write-chmod
  sequence. The new atomic path closes a microsecond-scale window where the
  file was world-readable.

- **`auth.get_docker_auth(registry_url)` host matching: substring → exact.**
  - Was: `if host in key:` (could match `registry.hippius.com` against a
    docker config entry for `registry.hippius.com.evil.example`).
  - Is: `if key_host == host:`.
  - Behavior is the same in practice for any real registry URL; a docker
    config entry that previously matched substring-only will silently stop
    matching. Security improvement; flag for completeness.

- **`upload_folder(..., max_workers=8)` parameter added** (default unchanged
  for existing callers).

- **CLI no longer strips whitespace from interactively-entered passwords.**
  Fixes a silent-corruption bug for passwords with trailing whitespace.

### Added

- **`If-Match` header on the revision commit** (`hippius_hub/file_upload.py`) —
  the registry-side closure of the audit H1 finding.
- **`ConcurrentManifestUpdateError`** — typed exception in `hippius_hub.errors`.
- **`TokenInput` typed dispatch** (`hippius_hub/_token.py`) — HF's three-state
  `token=None|True|False|str` argument is now resolved through a tagged-union
  dataclass instead of scattered `isinstance` / `is False` checks.
- **`upload_folder(max_workers=...)`** — caller-controllable parallelism on
  folder uploads.
- **45 Rust unit tests** (was 18) — chunk-math proptests, error-chain shape,
  retry classifier, shared-runtime singleton, 206-Partial-Content guard,
  AbortHandle semantics.
- **Behavioral end-to-end tests** for the Rust extension via real localhost
  HTTP servers: `test_chunked_download_partial_content.py` (D2),
  `test_chunked_download_abort.py` (D4), `test_uploader_retry.py` (U3),
  `test_download_verify_skip.py` (L6).
- **149+ Python tests** (was ~70) covering token-cache key separation,
  anonymous downloads, concurrent uploads, dry-run short-circuit, atomic
  token writes, atomic symlink replacement, the full CLI exit-code matrix
  via subprocess, and the previously-untested console client (28 functions,
  38 tests) and registry admin client (10 functions, 21 tests).
- **CI supply-chain gates**:
  - `cargo deny check` (advisories + licenses + bans + sources) — see
    `deny.toml` for the policy.
  - `pip-audit --strict` — Python CVE check.
  - `cargo clippy --all-targets --all-features -- -D warnings` — promotes
    the existing `[lints.clippy]` deny set (unwrap_used, panic, print_stdout,
    print_stderr, etc.) from documentation to enforcement.
  - **Dependabot** weekly grouped updates for `github-actions`, `pip`, and
    `cargo` ecosystems with a 7-day cooldown.
- **Workflow hardening**: SHA-pinned actions (not tags), least-privilege
  `permissions: contents: read`, `concurrency` group preventing CI-on-CI
  contention on `test/e2e-client`.

### Fixed

- **C1**: `auth.get_oci_bearer_token` now passes `timeout=DEFAULT_HTTP_TIMEOUT`
  on the token-service GET (previously no timeout → potential indefinite
  hang on a slow registry).
- **C2**: `token=False` is now honored as the HF anonymous sentinel
  end-to-end; `~/.docker/config.json` fallback is correctly gated.
- **C3**: Token file is now written via atomic-rename so it is never
  observable at a mode other than `0o600`. The previous write-then-chmod
  window has been closed.
- **D2**: `chunked_downloader.rs` now rejects HTTP 200 OK as a response to a
  `Range` request — without this, a broken proxy or registry that ignored
  the Range header could silently corrupt files.
- **D4**: Failed chunk requests now abort all in-flight sibling chunks via
  `AbortHandle`; the previous `buffer_unordered` early-return left
  background tasks running.
- **D6**: Per-chunk request timeout (5 minutes) added; closes the
  slow-loris hang vector where a fast handshake then dribbled bytes could
  hold a connection open indefinitely without tripping `connect_timeout`.
- **D8**: Local `DownloadError` / `UploadError` enums unified into a single
  `thiserror`-derived `CoreError` with `#[non_exhaustive]` and `#[source]`
  chains; Python now sees the full `caused by:` tail instead of a flattened
  Debug string.
- **H1**: Concurrent uploads to the same `repo_id:revision` no longer
  silently clobber each other; covered above under Breaking changes.
- **H2**: CLI `login` no longer `.strip()`s tokens with embedded whitespace.
- **L6**: `download_file_native` no longer uses `""` as an in-band "skipped
  verify" sentinel; covered above under Breaking changes.
- **M3**: registry bearer-token cache key now hashes the token value, so two
  users hitting the same repo with different tokens get distinct cache
  entries (previously the second user got the first user's JWT).
- **M4**: Malformed JWT payloads now emit a typed `UserWarning` instead of
  silently bypassing the cache. Non-object payloads (`null`, `42`, `[]`)
  no longer crash with `AttributeError`.
- **STRUCT-1**: All Rust async calls now share a single tokio runtime
  (`pyo3_async_runtimes::tokio::get_runtime`) instead of building one per
  call; closes a thread-leak vector.
- **`_create_symlink` TOCTOU**: `if exists(): remove() ... symlink()` race
  replaced with atomic-rename pattern. Eight-thread concurrent test in
  `tests/test_create_symlink_atomic.py` pins the fix.

### Security

- **RUSTSEC-2026-0104** (rustls-webpki CRL panic) closed via the reqwest
  0.12 upgrade. Was not exploitable in our code path (we don't parse CRLs),
  but the dependency is gone now.
- **`auth.login` write-then-chmod TOCTOU** closed; token file is never
  observable at a non-`0o600` mode.
- **`_create_symlink` TOCTOU** closed; concurrent downloaders no longer
  race on the snapshot symlink.
- **Registry token cache key** now hashes the token before use; raw bearer JWTs
  no longer appear in the in-memory cache as part of the key.

### Documented deferrals

- **RUSTSEC-2025-0020** (pyo3 0.22 `PyString::from_object`): ignored in
  `deny.toml` because we don't call the affected function. Remove when
  upgrading pyo3 to ≥0.24.1.
- **RUSTSEC-2025-0119** (`number_prefix` unmaintained): transitive via
  `indicatif`; no safe upgrade until upstream migrates to `unit-prefix`.

---

## [0.4.7] and earlier

Pre-audit history; see `git log`.
