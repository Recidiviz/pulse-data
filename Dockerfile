FROM python:3.11-slim-trixie AS recidiviz-init
ENV DEBIAN_FRONTEND=noninteractive
# NOTE: It is is extremely important that we do not delete this
# variable. One of our dependencies, dateparser, seems to require
# that TZ is defined (to be truly anything) in order to parse dates
# properly. If it is not defined, our date parsing will silently
# return None in a large set of circumstances which is of course,
# unideal.
ENV TZ=America/New_York
# Force-refresh libc6 to pick up the latest Ubuntu security patch (Aikido
# SOA #17233, critical). The registry-backed buildx cache below otherwise
# keeps replaying the base image's OS layer unchanged across releases, so
# `apt upgrade` alone does not actually pick up new patches release to
# release — this line's content is new, so it can't hit that cache.
RUN apt-get update -y && apt-get install --only-upgrade -y libc6 libc-bin
RUN apt update -y && apt upgrade -y
RUN apt-get update -y && apt install -y \
    locales \
    git \
    libxml2-dev libxslt1-dev \
    libpq-dev \
    libgeos-dev \
    build-essential \
    curl && rm -rf /var/lib/apt/lists/* && \
    apt-get clean
# Install dependencies for pymssql 
RUN apt-get update -y && \
    apt-get install -y freetds-dev gcc g++ unixodbc-dev
# Upgrade libbrotli explicitly: the apt layers above are served from the BuildKit
# registry cache, so a rebuild alone does not pick up newer Ubuntu package versions
# (CVE-2026-111497).
RUN apt-get update -y && \
    apt-get install -y --only-upgrade libbrotli1 libbrotli-dev && \
    rm -rf /var/lib/apt/lists/*
# Debian's locale-gen ignores its arguments and builds only what is uncommented
# in /etc/locale.gen, so without the sed the LC_ALL below is never generated.
RUN sed -i 's/^# *en_US.UTF-8 UTF-8/en_US.UTF-8 UTF-8/' /etc/locale.gen && locale-gen
ENV LC_ALL=en_US.UTF-8
ENV LC_CTYPE=en_US.UTF-8
ENV LANG=en_US.UTF-8
# Postgres pulls in tzdata which must have these set to stay noninteractive.
RUN ln -fs /usr/share/zoneinfo/America/New_York /etc/localtime
# Make stdout/stderr unbuffered. This prevents delay between output and cloud
# logging collection.
ENV PYTHONUNBUFFERED=1
RUN adduser recidiviz && mkdir /app && chown recidiviz /app/
USER recidiviz
RUN curl -s https://bootstrap.pypa.io/get-pip.py 2>&1 | python3.11
ENV PATH=/home/recidiviz/.local/bin:$PATH
RUN pip install "uv>=0.11.8" --user
# `uv run` must not sync when a container starts: a sync that finds anything to
# install or build downloads it from the package index, which makes startup slower
# and makes it fail whenever the index is unreachable.
ENV UV_NO_SYNC=1
WORKDIR /app

FROM recidiviz-init AS recidiviz-dev
USER root
# lsb-release and gnupg used to arrive via software-properties-common, which the
# base image no longer installs. The repo setup below needs both.
RUN apt update -y &&    \
    apt install -y      \
    apt-transport-https \
    gnupg               \
    iproute2            \
    lsb-release         \
    npm                 \
    vim                 \
    wget
# Debian 13 ships apt 3.0, which removed apt-key, so dearmor the key into
# /usr/share/keyrings directly and point signed-by at it.
RUN echo "deb [signed-by=/usr/share/keyrings/cloud.google.gpg]"              \
    "http://packages.cloud.google.com/apt cloud-sdk main" |             \
    tee -a /etc/apt/sources.list.d/google-cloud-sdk.list &&                  \
    curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg |       \
    gpg --dearmor -o /usr/share/keyrings/cloud.google.gpg &&                 \
    apt-get update -y && apt-get install google-cloud-cli -y
RUN wget -O /dev/stdout https://apt.releases.hashicorp.com/gpg             | \
    gpg --dearmor                                                          | \
    tee /usr/share/keyrings/hashicorp-archive-keyring.gpg &&                 \
    echo "deb [signed-by=/usr/share/keyrings/hashicorp-archive-keyring.gpg]" \
    "https://apt.releases.hashicorp.com $(lsb_release -cs) main"      | \
    tee /etc/apt/sources.list.d/hashicorp.list &&                            \
    # Note: this verison number should be kept in sync with the ones in .github/workflows/ci.yml,
    # .devcontainer/devcontainer.json, recidiviz/tools/deploy/terraform/terraform.tf, and
    # recidiviz/tools/deploy/deploy_helpers.sh
    apt-get update -y && apt-get install terraform -y &&               \
    apt-mark hold terraform
# Install postgres to be used by tests that need to write to a database from multiple threads.
ARG PG_VERSION=18
RUN wget --quiet -O - https://www.postgresql.org/media/keys/ACCC4CF8.asc | \
    gpg --dearmor -o /usr/share/keyrings/pgdg.gpg && \
    echo "deb [signed-by=/usr/share/keyrings/pgdg.gpg] http://apt.postgresql.org/pub/repos/apt/ `lsb_release -cs`-pgdg main" | tee /etc/apt/sources.list.d/pgdg.list && \
    apt-get update && apt-get install postgresql-${PG_VERSION} -y
ENV PATH=/usr/lib/postgresql/${PG_VERSION}/bin/:$PATH
RUN apt-get update -y && apt-get upgrade -y
USER recidiviz
RUN npm install prettier
COPY pyproject.toml /app/
COPY uv.lock /app/
# --no-install-project avoids installing the project itself (source code isn't copied yet)
# --python specifies Python 3.11 since the system default may be different
# The StepSecurity registry credential arrives as BuildKit secrets, which exist only
# for this RUN and never land in a layer or the pushed build cache. mode=0444 lets the
# non-root recidiviz user read them.
RUN --mount=type=secret,id=uv_index_username,required=true,mode=0444 \
    --mount=type=secret,id=uv_index_password,required=true,mode=0444 \
    UV_INDEX_STEPSECURITY_USERNAME="$(cat /run/secrets/uv_index_username)" \
    UV_INDEX_STEPSECURITY_PASSWORD="$(cat /run/secrets/uv_index_password)" \
    uv sync --all-extras --frozen --no-install-project --python python3.11
EXPOSE 8888

# Pin this stage to the native build platform so it always runs on the host
# architecture instead of being rebuilt once per target platform. The output
# (`yarn build`) is static JS/HTML/CSS with no architecture-dependent binaries,
# so the bundles produced here are safe to COPY into any target platform's
# final image. This avoids running webpack under QEMU emulation for arm64,
# which is dramatically slower than native.
FROM --platform=$BUILDPLATFORM node:22.23.5-alpine AS admin-panel-build
WORKDIR /usr/admin-panel
COPY ./frontends/admin-panel/package.json ./frontends/admin-panel/yarn.lock /usr/admin-panel/
COPY ./frontends/admin-panel/tsconfig.json ./frontends/admin-panel/.eslintrc.json /usr/admin-panel/
# Set a 5 minute timeout instead of the default 30s. For some reason, when building with the
# --platform argument, it takes longer to download packages from yarn.
RUN yarn config set network-timeout 300000
RUN yarn
COPY ./frontends/admin-panel/src /usr/admin-panel/src
COPY ./frontends/admin-panel/public /usr/admin-panel/public
RUN yarn build

FROM recidiviz-init AS recidiviz-app
# Add only the pyproject.toml/uv.lock first to ensure we cache `uv sync` when application code is updated but not the lock file
COPY --chown=recidiviz pyproject.toml /app/
COPY --chown=recidiviz uv.lock /app/
# --frozen ensures we use exactly what's in the lock file without updating it
# --no-install-project avoids installing the project itself (source code isn't copied yet)
# --python specifies Python 3.11 since the system default may be different
# See the recidiviz-dev stage for how the registry credential secrets are used.
RUN --mount=type=secret,id=uv_index_username,required=true,mode=0444 \
    --mount=type=secret,id=uv_index_password,required=true,mode=0444 \
    UV_INDEX_STEPSECURITY_USERNAME="$(cat /run/secrets/uv_index_username)" \
    UV_INDEX_STEPSECURITY_PASSWORD="$(cat /run/secrets/uv_index_password)" \
    uv sync --frozen --no-install-project --python python3.11
# Add the rest of the application code once all dependencies are installed
COPY --chown=recidiviz . /app
# Install the project itself now that its source is here. The lock file records it
# as an editable install, which needs the hatchling build backend from the package index. 
RUN --mount=type=secret,id=uv_index_username,required=true,mode=0444 \
    --mount=type=secret,id=uv_index_password,required=true,mode=0444 \
    UV_INDEX_STEPSECURITY_USERNAME="$(cat /run/secrets/uv_index_username)" \
    UV_INDEX_STEPSECURITY_PASSWORD="$(cat /run/secrets/uv_index_password)" \
    uv sync --frozen --python python3.11
# Add the built Admin Panel frontend to the image
COPY --chown=recidiviz --from=admin-panel-build /usr/admin-panel/build /app/frontends/admin-panel/build
# Add the current commit SHA as an env variable
ARG CURRENT_GIT_SHA=""
ENV CURRENT_GIT_SHA=${CURRENT_GIT_SHA}
EXPOSE 8080
