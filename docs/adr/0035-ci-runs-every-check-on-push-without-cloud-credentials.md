# ADR 0035: CI runs every check on push, without cloud credentials

- Status: Accepted by the owner, 2026-12-07
- Date: 2026-12-07

## Context

The repo has five uv projects (`simulator`, `spark`, `dbt`, `airflow`, `motherduck`), each with
pytest (no network) and ruff, plus `shellcheck` for `scripts/` and `terraform fmt`/`validate`
for three roots. All of it runs only when someone remembers to run it. Generated files
(`_silver.yml`, `_truth.yml`) can fall behind `platforms.yml` without anything noticing.

The repo is public on GitHub, and the owner commits directly to `main`. Logs from GitHub
Actions on a public repo are public.

## Decision

1. **GitHub Actions runs every check on each push to `main`,** and on pull requests should one
   ever be opened: per project `uv sync --locked`, `ruff check`, `ruff format --check`,
   `pytest`; `sim validate`; the generated dbt files regenerated and compared with
   `git diff --exit-code`; `shellcheck`; `terraform fmt -check` and `validate` after
   `init -backend=false` in each root. Phase 3's contract diff (ADR 0036) joins them.
2. **No cloud credentials in CI.** No OIDC role, no `terraform plan`, no dbt against Athena.
3. **Tests stay network-free.** The `spark` job fetches the Iceberg jar in a setup step,
   cached by version, before pytest runs.
4. **Supply-chain hygiene:** third-party actions pinned by commit SHA, Dependabot to update
   the pins, `permissions: contents: read` at workflow level, no `pull_request_target`.
5. **No branch protection:** a red `main` is fixed by the next commit, as the owner works.

## Alternatives considered

- **`terraform plan` through GitHub's OIDC provider and a read-only role:** keyless, so ADR
  0009 holds, and it is the production pattern. Rejected here because a public log would print
  account ids, `org`'s variables and ARNs, the real tfvars would have to become repository
  secrets, and `lakehouse` is destroyed most days, so its plan would be "add everything".
- **A scheduled dbt build on `dev` in AWS:** catches Athena-side breakage, but needs the stack
  up, costs money and has the same public-log problem.
- **pre-commit hooks only:** fast feedback, but they run only on machines that installed them,
  and they're easy to skip.

## Consequences

- Every check in CLAUDE.md's command list runs on every push, for free, with nothing to leak.
- What only AWS catches (an IAM action a job needs, SQL that Athena rejects) is still caught
  by each slice's gate run by hand, as in phases 1 and 2.
- The interview answer for production: plan on every pull request with an OIDC role whose
  trust names the repo and branch, the plan kept out of public logs, apply from the merge
  behind a protected environment.
