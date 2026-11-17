# The pipeline task image (airflow design D2 and D6, ADR 0022): the repo at one commit, the AWS CLI
# v2, uv, and the simulator/ and dbt/ environments synced from their lockfiles at build time, so a
# run downloads nothing. ECS runs the same commands as the laptop:
#   scripts/sim_run.sh day 2026-11-03
#   scripts/dbt_run.sh day 2026-11-03
# Built by scripts/image_push.sh from `git archive <commit>`, so the context is exactly the
# committed tree (no output/, truth/ or .venv/), and the commit is a label.
#
# Debian slim with Python 3.13 (dbt's requires-python is >=3.13,<3.14; the simulator's >=3.11).
# Two stages: the environments are synced in `build`, which has a C compiler (dbt-athena's mmh3
# has no ARM64 wheel for Python 3.13 and builds from source), and copied into the final image,
# which has none. Both stages use the same base, so the venvs' interpreter path is the same.
FROM python:3.13-slim-trixie AS build

RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*

# uv, pinned to the version that wrote the lockfiles.
COPY --from=ghcr.io/astral-sh/uv:0.13.6 /uv /uvx /usr/local/bin/

# Use the image's Python, never a downloaded one; copy (not link) packages into the venvs.
ENV UV_PYTHON=/usr/local/bin/python3.13 \
    UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1

WORKDIR /repo
# Dependencies first (their own layer, rebuilt only when a lockfile changes), then the code.
COPY simulator/pyproject.toml simulator/uv.lock simulator/
COPY dbt/pyproject.toml dbt/uv.lock dbt/
RUN uv sync --frozen --no-dev --no-install-project --project simulator \
    && uv sync --frozen --no-dev --no-install-project --project dbt
COPY . .
RUN uv sync --frozen --no-dev --project simulator \
    && uv sync --frozen --no-dev --project dbt

FROM python:3.13-slim-trixie

ARG AWS_CLI_VERSION=2.40.0
ARG GIT_COMMIT=unknown
LABEL org.opencontainers.image.revision="${GIT_COMMIT}" \
      org.opencontainers.image.source="lakehouse-showcase" \
      org.opencontainers.image.description="Lakehouse showcase pipeline steps (sim_run.sh, dbt_run.sh)"

# AWS CLI v2 (the scripts' S3 and STS calls), from AWS's official zip, pinned to the laptop's
# version. curl and unzip are only needed for the install.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl unzip \
    && curl -fsSL "https://awscli.amazonaws.com/awscli-exe-linux-aarch64-${AWS_CLI_VERSION}.zip" \
        -o /tmp/awscliv2.zip \
    && unzip -q /tmp/awscliv2.zip -d /tmp \
    && /tmp/aws/install \
    && rm -rf /tmp/aws /tmp/awscliv2.zip \
    && apt-get purge -y curl unzip && apt-get autoremove -y \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build /usr/local/bin/uv /usr/local/bin/uvx /usr/local/bin/
RUN useradd --create-home --uid 1000 lhs
COPY --from=build --chown=lhs:lhs /repo /repo
WORKDIR /repo
USER lhs

# At run time `uv run` uses the synced environments as they are: no lockfile check, no sync, no
# network (UV_NO_SYNC implies --frozen). dev dependencies (pytest, ruff) are not in the image.
# dbt's anonymous usage events are off: a task makes no calls but the pipeline's own.
ENV UV_PYTHON=/usr/local/bin/python3.13 \
    UV_PYTHON_DOWNLOADS=never \
    UV_NO_SYNC=1 \
    UV_OFFLINE=1 \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    LHS_IMAGE_COMMIT=${GIT_COMMIT}

# No entry point: the task definition's command is the script and its arguments.
CMD ["bash", "-c", "echo 'pass a command, e.g. scripts/dbt_run.sh day 2026-11-03' >&2; exit 2"]
