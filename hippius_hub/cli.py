"""`hippius-hub` command-line entry point.

Dispatches `download` / `upload` / `login` / `registry` / `models` subcommands
to the module-level functions in `hippius_hub.*`. Maps exceptions raised by
those functions to typed exit codes so CI wrappers can branch on the failure
mode (see `_format_download_error`).
"""
import argparse
import getpass
import json
import os
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from . import __version__, _sunset
from .auth import get_oci_bearer_token, login, resolve_token_value
from .constants import resolve_registry
from .file_download import _oci_repo_path, _validate_repo_type, hippius_hub_download
from ._repo_ops import _list_tags, _revision_digest_and_created, delete_repo
from . import console
from .console import ConsoleError


# Typed exit codes for non-exception failure modes — i.e. user-input
# validation errors and informational "not available" results that the
# typed-error dispatch in `_format_download_error` doesn't cover. Same
# 10+ codespace rationale as the download/upload exit codes: stay out of
# bash's reserved 1-2 range (1 = generic, 2 = misuse of shell builtin /
# argparse usage error) so shell wrappers can branch deterministically.
# Deliberately the SAME value `_format_download_error` maps
# `RepositoryNotFoundError` to, so the two routes to "this repo is gone" —
# the typed-exception dispatch and the two inline checks below — agree.
EXIT_REPO_NOT_FOUND = 11        # `revisions` / `repos delete` -> repo is gone
EXIT_NAMESPACE_TAKEN = 17       # `registry check <name>` -> name is taken
EXIT_INVALID_REPO_FORMAT = 18   # CLI arg `<project>/<repo>` is malformed


def _fmt_bytes(n) -> str:
    if n is None:
        return "—"
    n = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
        if n < 1024:
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} EB"


def _fmt_params(n) -> str:
    if not n:
        return "—"
    n = int(n)
    if n >= 1_000_000_000:
        return f"{n / 1_000_000_000:.1f}B"
    if n >= 1_000_000:
        return f"{n / 1_000_000:.1f}M"
    return f"{n:,}"


def _err(msg: str = "") -> None:
    """Print one line to stderr.

    Every error message goes here, never to stdout: a command whose stdout is
    redirected (`registry keys create ... > key.txt`) must not leave the error text
    in the file in place of the output, where a later `--password-stdin < key.txt`
    would send it as the password (issue #132).
    """
    print(msg, file=sys.stderr)


def _print_json(obj: Any):
    print(json.dumps(obj, indent=2, sort_keys=True, default=str))


def _format_download_error(e: Exception) -> tuple[str, int]:
    """Map a download/upload exception to (message, exit_code) for the CLI.

    Distinct exit codes let CI scripts and wrappers branch on the failure
    mode (retry on concurrent-write, prompt for auth on gated/disabled,
    abort on bad-revision typo) instead of swallowing every error as
    generic exit 1. Imports are kept local so the CLI startup path doesn't
    pull in huggingface_hub.errors when no failure has occurred.

    Exit codes:
        1  generic failure (unknown exception)
        2  reserved — argparse usage error (set elsewhere in cli.py)
        10 file not found in repo (EntryNotFoundError)
        11 repository not found (RepositoryNotFoundError)
        12 revision not found (RevisionNotFoundError)
        13 local cache miss (LocalEntryNotFoundError)
        14 access denied (GatedRepoError, DisabledRepoError)
        15 concurrent manifest write (ConcurrentManifestUpdateError)
        16 registry HTTP error (HfHubHTTPError)
        17 registry namespace not available (set by cmd_registry_check)
        18 malformed `<project>/<repo>` CLI argument (set by registry/models)

    Codes start at 10 (not 2) to avoid colliding with bash's reserved
    exit code 2 ("misuse of shell builtin") and argparse's default for
    usage errors — both of which the CLI already produces at the parser
    layer. A typed routing code that overlapped with those would be
    indistinguishable from a bad-argument failure to a shell wrapper.
    Codes 17 and 18 are non-exception paths (validated by the CLI itself
    before any HTTP call) so they don't appear in this function's
    dispatch — they're set inline by the registry/models handlers.
    Code 11 is reachable BOTH ways: dispatched here from
    `RepositoryNotFoundError`, and set inline as `EXIT_REPO_NOT_FOUND` by
    `revisions` (which gets `None` back from `_list_tags` rather than an
    exception) and by `repos delete` on a 404. Both routes must keep
    reporting the same code, which is why that constant is defined next to
    the others instead of written as a bare literal at the call sites.

    Ordering invariant: HF's typed exception hierarchy has three subclass
    relationships that matter here — LocalEntryNotFoundError <: Entry-
    NotFoundError; GatedRepoError <: RepositoryNotFoundError <:
    HfHubHTTPError, while DisabledRepoError <: HfHubHTTPError directly
    (NOT via RepositoryNotFoundError — that asymmetry is pinned by
    test_disabled_repo_is_not_subclass_of_repository_not_found); and
    ConcurrentManifestUpdateError <: HfHubHTTPError. The isinstance
    checks MUST run subclass-before-parent or a cache miss would be
    reported as a missing-in-repo file (10), a gated repo as 'not found'
    (11) instead of 'access denied' (14), and a 412 manifest collision
    as a generic HTTP error (16) instead of the actionable concurrent-
    write code (15).
    """
    from .errors import (
        ConcurrentManifestUpdateError,
        DisabledRepoError,
        EntryNotFoundError,
        GatedRepoError,
        HfHubHTTPError,
        LocalEntryNotFoundError,
        RepositoryNotFoundError,
        RevisionNotFoundError,
    )
    # Subclass-first: LocalEntryNotFoundError inherits from Entry-
    # NotFoundError. Checking the parent first would route every cache
    # miss to code 10 (file-not-found-in-repo) — wrong actionable hint.
    if isinstance(e, LocalEntryNotFoundError):
        return (f"❌ Local cache miss: {e}", 13)
    if isinstance(e, EntryNotFoundError):
        return (f"❌ File not found in repo: {e}", 10)
    # Subclass-first: GatedRepoError subclasses RepositoryNotFoundError
    # (auth-gated repos return 403, which HF models as a kind of "you
    # can't see this repo"). DisabledRepoError, despite being grouped
    # with Gated here for the same user-facing message, does NOT inherit
    # from RepositoryNotFoundError — but routing it first is still
    # required so it doesn't fall through to the generic HfHubHTTPError
    # arm below.
    if isinstance(e, (GatedRepoError, DisabledRepoError)):
        return (f"❌ Access denied: {e}", 14)
    if isinstance(e, RepositoryNotFoundError):
        return (f"❌ Repository not found: {e}", EXIT_REPO_NOT_FOUND)
    if isinstance(e, RevisionNotFoundError):
        return (f"❌ Revision not found: {e}", 12)
    # ConcurrentManifestUpdateError subclasses HfHubHTTPError; it must be
    # tested first so the actionable retry/serialize guidance survives.
    if isinstance(e, ConcurrentManifestUpdateError):
        return (
            f"❌ Concurrent write detected: {e}. Another writer pushed "
            f"to the same revision. Retry or serialize uploads externally.",
            15,
        )
    if isinstance(e, HfHubHTTPError):
        return (f"❌ Registry HTTP error: {e}", 16)
    return (f"❌ Operation failed: {e}", 1)


# ----- registry sub-commands -----

def cmd_registry_plans(_args):
    """List available pricing plans (`hippius-hub registry plans`)."""
    plans = console.list_plans()
    for p in plans:
        print(f"\n{p['name']} — {p['price_credits']:g} credits/mo")
        print(f"  private: {p['private_storage_gb']} GB")
        print(f"  public:  {p['public_storage_gb']} GB")
        print(f"  max projects: {p['max_projects']}")
        for f in p.get("features", []):
            print(f"    • {f}")


def cmd_registry_check(args):
    """Check whether a namespace is available (`hippius-hub registry check`)."""
    res = console.check_namespace(args.name)
    if res.get("available"):
        print(f"✅ {args.name} is available")
    else:
        _err(f"❌ {res.get('message') or 'taken'}")
        sys.exit(EXIT_NAMESPACE_TAKEN)


def _registry_host(url: str) -> str:
    """Strip the scheme from a registry URL, leaving the host `docker login` takes."""
    return url.replace("https://", "").replace("http://", "")


def _print_secret(user: str, secret: str) -> None:
    """Print a newly issued registry secret alone on stdout; its label goes to stderr.

    Every command that mints a secret (`registry provision`, `rotate-token`,
    `keys create`, `keys rotate`) writes the secret and nothing else to stdout, and
    its own messages to stderr. `cmd > key.txt` then captures exactly the secret,
    ready for `--password-stdin < key.txt`, while the login name and the hints stay
    on screen. The secret is never part of a suggested command line: a command the
    user or an agent copies would put it in shell history and in agent transcripts.
    """
    _err(f"  Login:  {user}")
    _err("  Secret: written alone to stdout, shown only ONCE. Redirect stdout to a")
    _err("          private file to keep it (cmd > key.txt).")
    sys.stderr.flush()
    print(secret, flush=True)


def _print_docker_login_hint(host: str, user: str) -> None:
    """Show how to log docker in with the secret read from stdin."""
    _err("To enable `docker push`/`pull`, pass the secret on stdin, not as an argument:")
    _err(f"  docker login {host} -u '{user}' --password-stdin < key.txt")


def _maybe_docker_login(host: str, user: str, secret: str, *, auto: bool):
    # Always persist creds to hippius-hub's own cache (~/.cache/hippius/hub/token).
    # The robot secret is shown only once by the API; if we don't save it here the
    # user has to rerun `hippius-hub login --username --password-stdin` by hand
    # before the next upload/download, which is a footgun.
    login(username=user, password=secret)

    if not auto:
        _print_docker_login_hint(host, user)
        return
    if not shutil.which("docker"):
        _err("ℹ️  docker CLI not found in PATH — skipping `docker login`.")
        _err("    hippius-hub's own auth is set up; only `docker push`/`pull` will be unavailable.")
        _print_docker_login_hint(host, user)
        return
    try:
        p = subprocess.run(
            ["docker", "login", host, "-u", user, "--password-stdin"],
            input=secret.encode(), capture_output=True,
            # Bound a wedged docker daemon (audit L8): hippius auth is already saved
            # above, so a hung `docker login` must not block the CLI indefinitely.
            timeout=60,
        )
    except subprocess.TimeoutExpired:
        _err("⚠️  docker login timed out (docker daemon unresponsive) — hippius auth "
             "is already saved; run `docker login` manually if you need docker push/pull.")
        return
    if p.returncode == 0:
        _err(f"✅ docker login {host} OK")
    else:
        _err(f"⚠️  docker login failed: {p.stderr.decode().strip()}")


def cmd_registry_provision(args):
    """Provision the user's registry namespace (`hippius-hub registry provision`)."""
    try:
        res = console.provision(args.namespace)
    except ConsoleError as e:
        if e.status_code == 402:
            _err(f"❌ Not enough credits: {e.body}")
        elif e.status_code == 409:
            _err(f"❌ {e.body}")
        elif e.status_code == 202:
            _err("⏳ Project is still being created. Poll `hippius-hub registry status`.")
        else:
            _err(f"❌ {e}")
        sys.exit(1)

    if res.get("idempotent"):
        _err(f"ℹ️  Project '{res['project_name']}' already exists ({res.get('plan_name')} plan).")
        _err("    Run `hippius-hub registry rotate-token` to get fresh docker credentials.")
        return

    if res.get("pending"):
        _err(f"⏳ {res.get('message') or 'Provisioning started in the background.'}")
        if res.get("details"):
            _err(f"   {res['details']}")
        _err("    Poll `hippius-hub registry status`.")
        return

    # A stuck row that the server self-recovered on this POST. The robot
    # secret stays encrypted at rest, so it's not in the response — we
    # tell the user to rotate to get a fresh one.
    if res.get("recovered"):
        _err(f"✅ Recovered '{res['project_name']}' — now {res.get('status')}.")
        _err(f"   {res.get('message') or 'Run `hippius-hub registry rotate-token` to get docker credentials.'}")
        return

    # Fresh provision: creds are returned exactly once.
    _err(f"✅ Created '{res['project_name']}' on the {res['plan_name']} plan.")
    _err(f"   Quota: {_fmt_bytes(res.get('storage_quota_bytes'))}")
    _err(f"   Registry: {res['registry_url']}")
    _err("Docker credentials (hippius-hub's own login is saved for you):")
    _print_secret(res['robot_login'], res['robot_secret'])
    host = _registry_host(res['registry_url'])
    _maybe_docker_login(host, res['robot_login'], res['robot_secret'], auto=args.docker_login)


def cmd_registry_status(_args):
    """Show provisioning status for the user's projects (`hippius-hub registry status`)."""
    res = console.provision_status()
    projects = res.get("projects") or []
    if not projects:
        print("No projects. Run `hippius-hub registry provision <namespace>`.")
        return
    for p in projects:
        print(f"  {p['project_name']:30} status={p['status']:12} plan={p.get('plan_name')}")


def cmd_registry_me(_args):
    """Show the active registry project (`hippius-hub registry me`)."""
    res = console.me()
    print(f"Project:   {res['project_name']}")
    print(f"Plan:      {res.get('plan_name')}")
    print(f"Status:    {res['status']}")
    print(f"Public:    {res['public']}")
    print(f"Quota:     {_fmt_bytes(res.get('storage_quota_bytes'))}")
    print(f"Registry:  {res['registry_url']}")
    print(f"Login:     {res.get('robot_login') or '—'}")


def cmd_registry_rotate(args):
    """Issue a fresh docker robot secret (`hippius-hub registry rotate-token`)."""
    # `me()` runs first: once the new secret is issued nothing may fail before it is
    # printed, or the secret is lost and the old one already stops working.
    host = _registry_host(console.me()['registry_url'])
    res = console.rotate_robot()
    _err("✅ New docker secret issued (hippius-hub's own login is saved for you).")
    _print_secret(res['robot_login'], res['robot_secret'])
    _maybe_docker_login(host, res['robot_login'], res['robot_secret'], auto=args.docker_login)


def cmd_registry_repos(args):
    """List the user's repositories (`hippius-hub registry repos`)."""
    res = console.list_repositories(page=args.page, page_size=args.page_size)
    if not res:
        print("No repositories.")
        return
    for r in res:
        full = r.get("name", "")
        repo = full.split("/", 1)[1] if "/" in full else full
        print(f"  {repo:40} artifacts={r.get('artifact_count', 0):4} "
              f"pulls={r.get('pull_count', 0):6} updated={r.get('update_time', '—')}")


def cmd_registry_repos_delete(args):
    """Delete a whole repository (`hippius-hub registry repos delete`).

    Mirrors `hf repos delete`: prompts for confirmation unless `--yes`, honors
    `--repo-type` / `--missing-ok` / `--token`, and prints a "Repo deleted"
    line on success. Unlike the sibling `registry` commands this hits Harbor's
    admin API (via `delete_repo`) rather than the console API, so its failures
    surface as httpx / RepositoryNotFoundError rather than ConsoleError — they
    are mapped to friendly messages and typed exit codes here instead of by the
    central ConsoleError handler in `main()`.
    """
    repo_type = args.repo_type or "model"
    if not args.yes:
        # Same wording as `hf repos delete` so muscle memory carries over.
        reply = input(
            f"You are about to permanently delete {repo_type} "
            f"'{args.repo_id}'. Proceed? [y/N] "
        ).strip().lower()
        if reply not in ("y", "yes"):
            print("Aborted.")
            return

    import httpx
    from .errors import RepositoryNotFoundError

    try:
        delete_repo(
            args.repo_id,
            token=args.token,
            repo_type=args.repo_type,
            missing_ok=args.missing_ok,
        )
    except RepositoryNotFoundError:
        # delete_repo raises this (not an httpx error) only when no credential
        # could be resolved for the Harbor admin call.
        _err("❌ Not logged in. Run `hippius-hub login` first.")
        sys.exit(1)
    except httpx.HTTPStatusError as e:
        status = e.response.status_code
        if status == 403:
            _err("❌ Deleting a repository requires admin permissions on the "
                 "project; the current credentials can't delete it.")
            sys.exit(1)
        if status == 404:
            _err(f"❌ Repository not found: {args.repo_id} "
                 f"(pass --missing-ok to ignore).")
            sys.exit(EXIT_REPO_NOT_FOUND)
        raise
    print(f"✅ Repo deleted: {args.repo_id}")


def cmd_registry_artifacts(args):
    """List artifacts inside one repository (`hippius-hub registry artifacts`)."""
    if "/" not in args.repo:
        _err(f"❌ Repo must be '<project>/<repo>', got '{args.repo}'.")
        _err("   Example: hippius-hub registry artifacts myorg/my-models")
        _err("   (run `hippius-hub registry me` to see your project name)")
        sys.exit(EXIT_INVALID_REPO_FORMAT)
    res = console.list_artifacts(args.repo, page=args.page, page_size=args.page_size)
    if not res:
        print("No artifacts.")
        return
    for a in res:
        tags = ", ".join(t for t in (a.get("all_tags") or []) if t) \
            or a.get("primary_tag") or "-"
        size = a.get("total_size_bytes")
        digest = a.get("digest", "")
        print(f"  {digest[:24]:24} tags={tags:20} size={_fmt_bytes(size):>10}  "
              f"indexed={a.get('indexed_at', '—')}")


def cmd_registry_usage(_args):
    """Show storage usage and 7-day history (`hippius-hub registry usage`)."""
    res = console.usage()
    live = res.get("live", {}) or {}
    print(f"Storage used:  {_fmt_bytes(live.get('storage_used_bytes'))}")
    print(f"Storage quota: {_fmt_bytes(live.get('storage_quota_bytes'))}")
    print(f"Artifacts:     {live.get('artifact_count') if live.get('artifact_count') is not None else '—'}")
    hist = res.get("history") or []
    if hist:
        print("\nLast 7 snapshots:")
        for s in hist[:7]:
            print(f"  {s['snapshot_at']}  storage={_fmt_bytes(s['storage_used_bytes'])}  "
                  f"repos={s['repo_count']}  artifacts={s['artifact_count']}")


def cmd_registry_publicity(args):
    """Toggle project public/private (`hippius-hub registry publicity`)."""
    new = args.value.lower() == "public"
    res = console.toggle_publicity(public=new)
    print(f"✅ Project is now {'public' if res['public'] else 'private'}")
    print(f"   Quota: {_fmt_bytes(res.get('storage_quota_bytes'))}")


def _resolve_plan_id(plan_arg: str) -> int:
    """Accept either an integer plan_id or a plan name (case-insensitive)."""
    if plan_arg.isdigit():
        return int(plan_arg)
    plans = console.list_plans() or []
    for p in plans:
        if p.get("name", "").lower() == plan_arg.lower():
            return p["id"]
    avail = ", ".join(p.get("name", "?") for p in plans) or "(no plans)"
    _err(f"❌ Unknown plan: {plan_arg!r}. Available: {avail}")
    sys.exit(1)


def cmd_registry_subscribe(args):
    """Subscribe to a plan on-chain (`hippius-hub registry subscribe`)."""
    plan_id = _resolve_plan_id(args.plan)
    res = console.subscribe(plan_id, pay_upfront=args.pay_upfront)
    print(f"✅ Subscription submitted for plan '{res.get('plan_name', plan_id)}'")
    print(f"   owner:          {res.get('owner') or '—'}")
    print(f"   extrinsic_hash: {res.get('extrinsic_hash')}")
    print(f"   block_hash:     {res.get('block_hash')}")
    print()
    print("Chain state will reflect in the next sync (~3 min).")
    print("Watch with: hippius-hub registry subscriptions")


def cmd_registry_subscriptions(_args):
    """List the user's active subscriptions (`hippius-hub registry subscriptions`)."""
    rows = console.list_subscriptions() or []
    if not rows:
        print("No subscriptions yet. Run `hippius-hub registry subscribe <plan>`.")
        return
    for r in rows:
        mark = "✅" if r.get("active") else "❌"
        nxt = r.get("next_charge_unix_day")
        print(f"  {mark} #{r['subscription_id']:<6} {r['plan_name']:20} "
              f"paid/mo={r.get('paid_per_month', 0)}  "
              f"next_unix_day={nxt or '—'}  synced={r.get('synced_at')}")
        if not r.get("active") and r.get("cancelled_at"):
            print(f"     (cancelled at {r['cancelled_at']} — 30-day grace running)")


def cmd_registry_unsubscribe(args):
    """Cancel a subscription by on-chain ID (`hippius-hub registry unsubscribe`)."""
    res = console.cancel_subscription(args.subscription_id)
    print(f"✅ Cancel submitted for subscription #{res.get('subscription_id', args.subscription_id)}")
    print(f"   extrinsic_hash: {res.get('extrinsic_hash')}")
    print(f"   block_hash:     {res.get('block_hash')}")
    print()
    print("Grace period: 30 days. Robot/docker login stops working on the")
    print("next sync (~3 min). Artifacts + project survive until grace expires.")
    print("Re-subscribe within 30 days to keep everything.")


# ----- registry keys sub-commands -----

_ROLE_CHOICES = ["read", "push", "push-delete", "admin"]


def _print_key_row(k: dict) -> None:
    exp = k.get("expires_at") or "never"
    last_used = k.get("last_used_at") or "—"
    print(f"  #{k['id']:<5} {k['name']:20} role={k['role']:12} "
          f"expires={exp:<25} last_used={last_used}")
    print(f"        login={k['login']}")


def cmd_registry_keys_list(_args):
    """List per-project API keys (`hippius-hub registry keys list`)."""
    rows = console.list_keys() or []
    if not rows:
        print("No keys yet. Create one with: hippius-hub registry keys create <name> --role read")
        return
    print(f"{len(rows)} key(s):")
    for r in rows:
        _print_key_row(r)


def _print_hub_login_hint(user: str) -> None:
    """Show how to save a key for `upload`/`download` with the secret read from stdin."""
    _err("To use this key for `upload`/`download`, pass the secret on stdin:")
    _err(f"  hippius-hub login --username '{user}' --password-stdin < key.txt")


def cmd_registry_keys_create(args):
    """Create a new role-scoped API key (`hippius-hub registry keys create`)."""
    res = console.create_key(args.name, args.role, expires_days=args.expires_days)
    _err(f"✅ Key '{res['name']}' created — role={res['role']}")
    _print_secret(res["login"], res["secret"])
    _err("  Lost it? `hippius-hub registry keys rotate <key-number>` issues a new one.")
    # `docker_login_cmd` embeds the secret (`docker login HOST -u USER -p SECRET`),
    # so only its host is used and the command itself is never printed.
    host = res["docker_login_cmd"].split(" ")[2]
    if args.docker_login:
        _maybe_docker_login(host, res["login"], res["secret"], auto=True)
        return
    _print_hub_login_hint(res["login"])
    _print_docker_login_hint(host, res["login"])


def cmd_registry_keys_show(args):
    """Show one API key without its secret (`hippius-hub registry keys show`)."""
    res = console.show_key(args.key_id)
    _print_key_row(res)


def cmd_registry_keys_rotate(args):
    """Rotate the secret for one API key (`hippius-hub registry keys rotate`)."""
    res = console.rotate_key(args.key_id)
    _err(f"✅ Key '{res['name']}' rotated")
    _print_secret(res["login"], res["secret"])
    _print_hub_login_hint(res["login"])


def cmd_registry_keys_revoke(args):
    """Delete an API key irreversibly (`hippius-hub registry keys revoke`)."""
    console.revoke_key(args.key_id)
    print(f"✅ Key #{args.key_id} revoked. Its docker login will stop working immediately.")


# ----- models sub-commands -----

def cmd_models_list(args):
    """Search the AI model index (`hippius-hub models list`)."""
    res = console.models_list(
        fmt=args.format, architecture=args.arch, quantization=args.quant,
        min_params=args.min_params or None, max_params=args.max_params or None,
        q=args.q, mine=args.mine, page=args.page, page_size=args.page_size,
    )
    if args.json:
        _print_json(res)
        return
    total = res.get("total", 0)
    print(f"Found {total} model(s):")
    for m in res.get("results", []):
        own = " [mine]" if m.get("is_mine") else (" [public]" if m.get("is_public") else "")
        print(f"  {m['project']}/{m['repo']:30} {(m.get('format') or '—'):12} "
              f"arch={m.get('architecture') or '—':10} params={_fmt_params(m.get('parameter_count')):>7}  "
              f"quant={m.get('quantization') or '—':6}  size={_fmt_bytes(m.get('total_size_bytes')):>9}{own}")


def cmd_models_show(args):
    """Show one model's versions or a specific reference (`hippius-hub models show`)."""
    parts = args.repo_id.split("/", 1)
    if len(parts) != 2:
        _err("❌ repo_id must be <project>/<repo>")
        sys.exit(EXIT_INVALID_REPO_FORMAT)
    project, repo = parts
    if args.reference:
        res = console.model_detail(project, repo, args.reference)
        if args.json:
            _print_json(res)
            return
        print(f"\n{res['project']}/{res['repo']}  tag={res.get('primary_tag') or '—'}")
        print(f"  Format:   {res.get('format')}")
        print(f"  Arch:     {res.get('architecture') or '—'}")
        print(f"  Params:   {_fmt_params(res.get('parameter_count'))}")
        print(f"  Quant:    {res.get('quantization') or '—'}")
        print(f"  Size:     {_fmt_bytes(res.get('total_size_bytes'))}")
        print(f"  Digest:   {res.get('digest')}")
        print("  Files:")
        for f in res.get("files", []):
            print(f"    {f['filename']:40} {(f.get('format') or '—'):12} {_fmt_bytes(f['size_bytes'])}")
        print(f"\n  pull: {res.get('pull_command')}")
    else:
        res = console.model_repo(project, repo)
        if args.json:
            _print_json(res)
            return
        print(f"\n{project}/{repo} — {res.get('total', 0)} version(s):")
        for a in res.get("artifacts", []):
            print(f"  tag={a.get('primary_tag') or '—':10} "
                  f"params={_fmt_params(a.get('parameter_count')):>7}  "
                  f"size={_fmt_bytes(a.get('total_size_bytes')):>9}  "
                  f"indexed={a.get('indexed_at')}")


def cmd_models_formats(_args):
    """Show available model filter values (`hippius-hub models formats`)."""
    res = console.models_formats()
    print("Available filters:")
    print(f"  formats:        {', '.join(res.get('formats') or [])}")
    print(f"  architectures:  {', '.join(res.get('architectures') or [])}")
    print(f"  quantizations:  {', '.join(res.get('quantizations') or [])}")


# ----- revisions -----

def cmd_revisions(args):
    _validate_repo_type(args.repo_type)
    oci_repo = _oci_repo_path(args.repo_id, args.repo_type)
    registry = resolve_registry(None)
    oci_token = get_oci_bearer_token(oci_repo, resolve_token_value(None), push=False)
    tags = _list_tags(registry, oci_repo, oci_token)
    if tags is None:
        _err("❌ Repository not found.")
        # 11, not 1: this is exactly the RepositoryNotFoundError condition the
        # exit-code contract in `_format_download_error` documents. It answered
        # 1 here, so a wrapper could not tell "this repo is gone" apart from any
        # other generic failure — and the sibling 401 path (deleted namespace)
        # exited 1 too, via an uncaught traceback.
        sys.exit(EXIT_REPO_NOT_FOUND)
    if not tags:
        print("No revisions yet.")
        return

    # One GET per tag (fetch_manifest returns both the digest header and the created
    # annotation, so the old per-tag HEAD was redundant), fanned out concurrently:
    # 2N serial round-trips -> N parallel. Rows are re-sorted below, so completion
    # order doesn't matter.
    def _row(tag):
        digest, created = _revision_digest_and_created(registry, oci_repo, tag, oci_token)
        return {"revision": tag, "digest": digest, "created": created}

    with ThreadPoolExecutor(max_workers=8) as ex:
        rows = list(ex.map(_row, tags))

    # Newest first: revisions carrying an upload timestamp sort above those
    # without (e.g. pushed by other tooling); ties break on the revision name.
    rows.sort(key=lambda r: (r["created"] or "", r["revision"]), reverse=True)

    if args.json:
        _print_json(rows)
        return

    print(f"{len(rows)} revision(s) for {args.repo_id}:")
    marked_latest = False
    for r in rows:
        short = r["digest"][:24] if r["digest"] else "—"
        latest = ""
        if not marked_latest and r["created"]:
            latest = "  (latest)"
            marked_latest = True
        print(f"  {r['revision']:12} {short:26} created={r['created'] or '—'}{latest}")


# ----- top-level -----

def _build_parser() -> argparse.ArgumentParser:
    """Construct the full argparse tree.

    Kept separate from main() so the wiring (~150 lines of add_parser /
    add_argument / set_defaults) doesn't drown the dispatch logic. The
    parser is pure data: building it has no side effects, so tests can
    instantiate it in isolation.
    """
    parser = argparse.ArgumentParser(
        prog="hippius-hub",
        description=f"Hippius Hub CLI v{__version__} — registry namespaces, AI model index, "
                    f"and fast model downloads.",
    )
    parser.add_argument("-V", "--version", action="version",
                        version=f"hippius-hub {__version__}")
    sub = parser.add_subparsers(dest="command", help="Available commands")

    # Download (existing)
    d = sub.add_parser("download", help="Download a file from a repository")
    d.add_argument("repo_id"); d.add_argument("filename")
    d.add_argument("--revision", default="main")
    d.add_argument("--chunk-size", type=int, default=None,
                   help="Chunk size in bytes (defaults to the library default)")
    d.add_argument("--cache-dir", default=None)
    d.add_argument("--verify-hash", action="store_true")

    # Upload (existing)
    u = sub.add_parser("upload", help="Upload a file or folder to a repository")
    u.add_argument("repo_id"); u.add_argument("local_path")
    u.add_argument("--revision", default="main")

    # Revisions: list a repository's revisions, newest first.
    rev = sub.add_parser("revisions", help="List a repository's revisions, newest first")
    rev.add_argument("repo_id")
    rev.add_argument("--repo-type", default=None)
    rev.add_argument("--json", action="store_true")
    rev.set_defaults(func=cmd_revisions)

    # Diagnose: probe the transfer path for a file and print a shareable report
    dg = sub.add_parser("diagnose",
                        help="Diagnose download/upload speed for a file and print a shareable report")
    dg.add_argument("repo_id"); dg.add_argument("filename")
    dg.add_argument("--revision", default="main")
    dg.add_argument("--probe-mb", type=int, default=32,
                    help="How many MB to fetch for the throughput test (default 32)")
    dg.add_argument("--json", action="store_true", help="Emit the raw report as JSON")
    dg.add_argument("--verbose", action="store_true", help="Enable verbose transport logging")

    # Login: accepts EITHER docker registry creds OR a Hippius API token.
    l = sub.add_parser("login", help="Save credentials. Use --hippius-token for the console API, --username with --password-stdin for the docker registry, or --token for either.")
    l.add_argument("--username")
    lpw = l.add_mutually_exclusive_group()
    lpw.add_argument("--password",
                     help="Registry password or key secret. Visible in shell history and "
                          "the process list; prefer --password-stdin.")
    lpw.add_argument("--password-stdin", action="store_true",
                     help="Read the password from stdin (one line, trailing newline "
                          "dropped), e.g. `< key.txt`")
    l.add_argument("--token", help="Legacy docker-registry token")
    l.add_argument("--hippius-token", help="API token from console.hippius.com")

    # Registry sub-tree (wraps api.hippius.com).
    reg = sub.add_parser("registry", help="Manage your registry namespace, repos, and quota")
    regsub = reg.add_subparsers(dest="registry_cmd")

    regsub.add_parser("plans", help="List available pricing plans").set_defaults(func=cmd_registry_plans)

    rc = regsub.add_parser("check", help="Check if a namespace is available")
    rc.add_argument("name"); rc.set_defaults(func=cmd_registry_check)

    rp = regsub.add_parser("provision", help="Provision your registry namespace")
    rp.add_argument("namespace")
    rp.add_argument("--docker-login", action="store_true",
                    help="Also run `docker login` so `docker push`/`pull` works "
                         "(hippius-hub's own auth is always persisted regardless)")
    rp.set_defaults(func=cmd_registry_provision)

    regsub.add_parser("status", help="Polling status for in-flight provisioning"
                     ).set_defaults(func=cmd_registry_status)
    regsub.add_parser("me", help="Show my active project").set_defaults(func=cmd_registry_me)

    rr = regsub.add_parser("rotate-token", help="Issue a new docker secret")
    rr.add_argument("--docker-login", action="store_true",
                    help="Also run `docker login` so `docker push`/`pull` works "
                         "(hippius-hub's own auth is always re-persisted regardless)")
    rr.set_defaults(func=cmd_registry_rotate)

    rrepos = regsub.add_parser("repos", help="List my repositories (or `repos delete` to remove one)")
    rrepos.add_argument("--page", type=int, default=1)
    rrepos.add_argument("--page-size", type=int, default=50)
    rrepos.set_defaults(func=cmd_registry_repos)
    # Sub-tree so bare `registry repos` still lists (parent default func) while
    # `registry repos delete <repo>` mirrors `hf repos delete`.
    rreposub = rrepos.add_subparsers(dest="repos_cmd")
    rrd = rreposub.add_parser("delete", help="Delete a whole repository (irreversible)")
    rrd.add_argument("repo_id", metavar="<project>/<repo>",
                     help="Repository to delete, e.g. myorg/my-model")
    rrd.add_argument("--repo-type", default=None,
                     help="model (default), dataset, or space")
    rrd.add_argument("--token", default=None,
                     help="Explicit auth token; defaults to your saved login")
    rrd.add_argument("--missing-ok", action="store_true",
                     help="Do not error if the repository does not exist")
    rrd.add_argument("-y", "--yes", action="store_true",
                     help="Answer yes to the confirmation prompt automatically")
    rrd.set_defaults(func=cmd_registry_repos_delete)

    rart = regsub.add_parser("artifacts", help="List artifacts in one repo")
    rart.add_argument("repo", metavar="<project>/<repo>",
                      help="Two-segment repo path, e.g. myorg/my-models")
    rart.add_argument("--page", type=int, default=1)
    rart.add_argument("--page-size", type=int, default=50)
    rart.set_defaults(func=cmd_registry_artifacts)

    regsub.add_parser("usage", help="Show storage usage + 7d history"
                     ).set_defaults(func=cmd_registry_usage)

    rpub = regsub.add_parser("publicity", help="Toggle public/private (quota changes)")
    rpub.add_argument("value", choices=["public", "private"])
    rpub.set_defaults(func=cmd_registry_publicity)

    rs = regsub.add_parser("subscribe",
                           help="Subscribe to a plan on-chain (debits your own credits)")
    rs.add_argument("plan", help="Plan name (e.g. 'Free', 'Builder', 'Pro') or numeric plan_id")
    rs.add_argument("--pay-upfront", type=int, default=None,
                    help="Pay upfront for N months (1-24). Default = monthly.")
    rs.set_defaults(func=cmd_registry_subscribe)

    regsub.add_parser("subscriptions",
                      help="List my current subscriptions (synced from chain every ~3 min)"
                      ).set_defaults(func=cmd_registry_subscriptions)

    ru = regsub.add_parser("unsubscribe",
                           help="Cancel a subscription by its on-chain ID. 30-day grace.")
    ru.add_argument("subscription_id", type=int, help="On-chain SubscriptionId (u32)")
    ru.set_defaults(func=cmd_registry_unsubscribe)

    # Per-project API keys (role-scoped Harbor robots). The bootstrap admin
    # robot from `registry provision` is separate; `rotate-token` still
    # rotates that one. These commands manage the EXTRA keys.
    rkeys = regsub.add_parser("keys", help="Per-project API keys (CI, read-only, etc.)")
    rkeyssub = rkeys.add_subparsers(dest="keys_cmd")

    rkeyssub.add_parser("list", help="List keys for the active project"
                       ).set_defaults(func=cmd_registry_keys_list)

    rkc = rkeyssub.add_parser("create", help="Create a new key (returns secret ONCE)")
    rkc.add_argument("name", help="Short slug; becomes `robot$<project>+<name>` on the registry")
    rkc.add_argument("--role", required=True, choices=_ROLE_CHOICES,
                     help="ACL preset: read = pull/list; push = read + push/create; "
                          "push-delete = push + delete; admin = full project")
    rkc.add_argument("--expires-days", type=int, default=None,
                     help="Days until the key expires. Omit for no expiry.")
    rkc.add_argument("--docker-login", action="store_true",
                     help="Also run `docker login` so `docker push`/`pull` works")
    rkc.set_defaults(func=cmd_registry_keys_create)

    rks = rkeyssub.add_parser("show", help="Show one key (no secret)")
    rks.add_argument("key_id", type=int)
    rks.set_defaults(func=cmd_registry_keys_show)

    rkr = rkeyssub.add_parser("rotate", help="Rotate the secret for one key")
    rkr.add_argument("key_id", type=int)
    rkr.set_defaults(func=cmd_registry_keys_rotate)

    rkrv = rkeyssub.add_parser("revoke", help="Delete a key (irreversible)")
    rkrv.add_argument("key_id", type=int)
    rkrv.set_defaults(func=cmd_registry_keys_revoke)

    # Models sub-tree
    mod = sub.add_parser("models", help="Search and inspect the AI model index")
    modsub = mod.add_subparsers(dest="models_cmd")

    ml = modsub.add_parser("list", help="Search the model index")
    ml.add_argument("--format")
    ml.add_argument("--arch", "--architecture", dest="arch")
    ml.add_argument("--quant", "--quantization", dest="quant")
    ml.add_argument("--min-params", type=int, default=0)
    ml.add_argument("--max-params", type=int, default=0)
    ml.add_argument("-q", "--query", dest="q")
    ml.add_argument("--mine", action="store_true", help="Restrict to your own models")
    ml.add_argument("--page", type=int, default=1)
    ml.add_argument("--page-size", type=int, default=25)
    ml.add_argument("--json", action="store_true")
    ml.set_defaults(func=cmd_models_list)

    ms = modsub.add_parser("show", help="Show a model (all versions, or a specific ref)")
    ms.add_argument("repo_id", help="<project>/<repo>")
    ms.add_argument("reference", nargs="?", default=None,
                    help="tag or sha256 digest; omit to list all versions")
    ms.add_argument("--json", action="store_true")
    ms.set_defaults(func=cmd_models_show)

    modsub.add_parser("formats", help="Show available filter values"
                     ).set_defaults(func=cmd_models_formats)

    return parser


def _cmd_download(args):
    _err(f"Downloading {args.filename} from {args.repo_id} (revision: {args.revision})...")
    if args.chunk_size is not None:
        os.environ["HIPPIUS_CHUNK_SIZE"] = str(args.chunk_size)
    if args.verify_hash:
        os.environ["HIPPIUS_VERIFY_HASH"] = "1"
    try:
        path = hippius_hub_download(
            repo_id=args.repo_id, filename=args.filename, revision=args.revision,
            cache_dir=args.cache_dir,
        )
        print(f"✅ File downloaded to: {path}")
    except Exception as e:
        _exit_with_download_error(e)


def _cmd_upload(args):
    # Imported lazily so `hippius-hub --help` / `download` don't pay the
    # cost of pulling in the upload path (huggingface_hub.HfApi etc.).
    from .file_upload import hippius_hub_upload
    try:
        hippius_hub_upload(repo_id=args.repo_id, local_path=args.local_path, revision=args.revision)
    except Exception as e:
        _exit_with_download_error(e)


def _cmd_diagnose(args):
    # --verbose surfaces per-chunk transport logs (Rust tracing + Python logging).
    # Set before the import so the native layer picks it up on first call.
    if args.verbose:
        os.environ["HIPPIUS_DEBUG"] = "1"
    from .diagnose import format_report, run_diagnose
    # Errors are allowed to bubble here: a failed/hung phase is itself the
    # diagnostic signal we want the user to see and report.
    report = run_diagnose(
        repo_id=args.repo_id, filename=args.filename, revision=args.revision,
        probe_bytes=args.probe_mb * 1024 * 1024,
    )
    if args.json:
        _print_json(report)
    else:
        print(format_report(report))


def _read_password_stdin() -> str:
    """Read a secret from stdin for `login --password-stdin`.

    Drops only the line ending a file or `echo` adds (`docker login --password-stdin`
    does the same); any other whitespace is part of the secret, see
    `test_cli_login_no_strip`.
    """
    password = sys.stdin.read()
    if password.endswith("\n"):
        password = password[:-1]
    if password.endswith("\r"):
        password = password[:-1]
    if not password:
        _err("❌ --password-stdin read an empty password from stdin.")
        sys.exit(1)
    if "\n" in password:
        _err("❌ --password-stdin read more than one line. Pass only the secret, e.g. the "
             "stdout of `hippius-hub registry keys create`.")
        sys.exit(1)
    return password


def _cmd_login(args):
    if args.hippius_token:
        console.save_api_token(args.hippius_token)
        print("✅ Hippius API token saved.")
        return
    username = args.username
    password = args.password
    token = args.token
    if args.password_stdin:
        if not username:
            _err("❌ --password-stdin needs --username (the login printed with the secret).")
            sys.exit(1)
        password = _read_password_stdin()
    if not token and not (username and password):
        print("Get your API token from https://console.hippius.com, then run:")
        print("  hippius-hub login --hippius-token <token>")
        print()
        print("Alternatively, log in with docker registry credentials:")
        username = input("Username: ").strip()
        if username:
            # Do NOT strip(): a password that legitimately ends in
            # whitespace would silently lose those bytes and produce
            # a misleading 401 with no diagnostic clue.
            password = getpass.getpass("Password or CLI secret: ")
        else:
            token = getpass.getpass("Token: ")
    try:
        login(username=username, password=password, token=token)
    except ValueError as e:
        _err(f"❌ Login failed: {e}")
        sys.exit(1)


def _exit_with_download_error(e: Exception) -> None:
    """Print `_format_download_error`'s message and exit with its code."""
    msg, code = _format_download_error(e)
    _err(msg)
    sys.exit(code)


def _handle_console_error(e: ConsoleError) -> None:
    """Map a ConsoleError to a user-facing message and exit.

    The 401 branch is what the user hits when their token expired or was
    never set — the message points them at the exact command and URL,
    rather than a stack-traced 'HTTP 401'. 404 surfaces the server's own
    body so 'project not found' vs 'plan not found' stay distinguishable
    without parsing JSON in the CLI layer.
    """
    if e.status_code == 401:
        _err("❌ Not logged in. Run `hippius-hub login --hippius-token <token>` "
             "(get one from https://console.hippius.com).")
    elif e.status_code == 404:
        _err(f"❌ Not found: {e.body}")
    else:
        _err(f"❌ {e}")
    sys.exit(1)


def main():
    """Parse argv and dispatch to the matching `_cmd_*` handler."""
    parser = _build_parser()
    args = parser.parse_args()

    # Best-effort "you're out of date" notice. Runs after parse_args() so
    # `--help`/`--version` (which argparse exits out of internally) stay
    # untouched. Wrapped defensively even though check_for_update() already
    # swallows its own errors — an update nag must never be able to take
    # down an otherwise-working command.
    try:
        from ._update_check import check_for_update
        check_for_update()
    except Exception:
        pass

    handlers = {
        "download": _cmd_download,
        "upload": _cmd_upload,
        "login": _cmd_login,
        "revisions": cmd_revisions,
        "diagnose": _cmd_diagnose,
    }
    if args.command in handlers:
        # Backstop so an *expected* registry condition can never reach the user
        # as a stack trace. `download`/`upload` already route their own failures
        # through _format_download_error; `revisions`/`diagnose` did not, so a
        # 401 from a deleted namespace surfaced as a raw httpx.HTTPStatusError
        # traceback. Deliberately narrow — only huggingface_hub's typed error
        # families are caught, so a genuine bug (TypeError, KeyError, ...) still
        # bubbles up with its traceback intact rather than being flattened into
        # a tidy but undebuggable message. NotImplementedError is the one
        # non-HF addition: it is this package's own "unsupported input" signal
        # (the dataset/space repo_type gate, rejected HF kwargs), an expected
        # refusal the user must act on, not a defect.
        from .errors import EntryNotFoundError, HfHubHTTPError
        try:
            handlers[args.command](args)
        except (HfHubHTTPError, EntryNotFoundError, NotImplementedError) as e:
            _exit_with_download_error(e)
        return
    if args.command in ("registry", "models"):
        # A plain stderr line, not a warning: a CLI user wants the text, not the
        # `file:line: FutureWarning:` prefix. `models` reads the console's model index,
        # not Harbor, so it gets no notice beyond the import warning.
        if args.command == "registry":
            _err(_sunset.shutdown_notice(
                "hippius-hub registry",
                "Manage repositories with the `hf` CLI from huggingface_hub with "
                "HF_ENDPOINT set. Once registry.hippius.com moves to the Hub, log docker "
                "in with a hip_ key: docker login registry.hippius.com -u <anything> "
                "--password-stdin; until then your current docker login keeps working. "
                f"{_sunset.KEY_HINT} {_sunset.FORGET_API_TOKEN}",
            ))
        if not hasattr(args, "func"):
            parser.print_help(sys.stderr)
            sys.exit(1)
        try:
            args.func(args)
        except ConsoleError as e:
            _handle_console_error(e)
        except NotImplementedError as e:
            _exit_with_download_error(e)
        return
    parser.print_help(sys.stderr)
    sys.exit(1)


if __name__ == "__main__":
    main()