# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2024 Recidiviz, Inc.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.
# =============================================================================
"""Deployment related constants"""
from google.cloud.devtools.cloudbuild_v1 import Volume

from recidiviz.tools.deploy.cloud_build.artifact_registry_repository import ImageKind

TERRAFORM_VERSION = "1.11.4"
TERRAFORM_WORKDIR = "/workspace/recidiviz/tools/deploy/terraform/"

# Builder images
BUILDER_GCLOUD = "gcr.io/google.com/cloudsdktool/cloud-sdk:slim"
BUILDER_DOCKER = "gcr.io/cloud-builders/docker"
BUILDER_ALPINE = "alpine"
# Pinned by digest of the multi-arch index for hashicorp/terraform:{TERRAFORM_VERSION}.
TERRAFORM_IMAGE_DIGEST = (
    "sha256:5820b87995595425074f881500a037b0ccd41158d0d9b44d78f5f120612f2d3d"
)
BUILDER_TERRAFORM = f"hashicorp/terraform@{TERRAFORM_IMAGE_DIGEST}"
BUILDER_GIT = "gcr.io/cloud-builders/git"

# Binaries
CLOUD_SQL_PROXY_URI = "https://storage.googleapis.com/cloud-sql-connectors/cloud-sql-proxy/v2.11.4/cloud-sql-proxy.linux.amd64"

DOCKER_CREDENTIAL_HELPER = (
    "https://github.com/GoogleCloudPlatform/docker-credential-gcr"
    "/releases/download/v2.1.22/docker-credential-gcr_linux_amd64-2.1.22.tar.gz"
)


# Map of ImageKind to docker files and Docker build stage targets
IMAGE_DOCKERFILES: dict[ImageKind, tuple[str, str | None]] = {
    ImageKind.APP_ENGINE: ("Dockerfile", "recidiviz-app"),
    ImageKind.RECIDIVIZ_BASE: ("Dockerfile.recidiviz-base", None),
    ImageKind.CASE_TRIAGE_PATHWAYS: ("Dockerfile.case-triage-pathways", None),
    ImageKind.DATAFLOW: ("recidiviz/pipelines/Dockerfile.pipelines", None),
    ImageKind.DATAFLOW_DEV: ("recidiviz/pipelines/Dockerfile.pipelines", None),
}

# Standard x86-64 architecture used by most cloud infrastructure (GCP, AWS),
# CI runners, and Intel/AMD desktop machines.
PLATFORM_LINUX_AMD64 = "linux/amd64"

# ARM 64-bit architecture used by Apple Silicon Macs (M1/M2/M3/M4) and
# ARM-based cloud instances (e.g. GCP T2A, AWS Graviton).
PLATFORM_LINUX_ARM64 = "linux/arm64"

# Platforms to build each image kind for. Images that are pulled and run locally
# (e.g. for the admin panel via docker-compose) include arm64 so they work
# natively on Apple Silicon Macs. Images that only run in GCP (e.g. Dataflow
# pipelines) only need amd64.
IMAGE_BUILD_PLATFORMS: dict[ImageKind, list[str]] = {
    ImageKind.APP_ENGINE: [PLATFORM_LINUX_AMD64, PLATFORM_LINUX_ARM64],
    ImageKind.RECIDIVIZ_BASE: [PLATFORM_LINUX_AMD64, PLATFORM_LINUX_ARM64],
    ImageKind.CASE_TRIAGE_PATHWAYS: [PLATFORM_LINUX_AMD64, PLATFORM_LINUX_ARM64],
    ImageKind.DATAFLOW: [PLATFORM_LINUX_AMD64],
    ImageKind.DATAFLOW_DEV: [PLATFORM_LINUX_AMD64],
}

# Cross-image build dependencies: the dependent image's Dockerfile FROMs the
# dependency image, so the dependent build must wait for the dependency build
# to finish pushing before it starts.
IMAGE_BUILD_DEPENDENCIES: dict[ImageKind, list[ImageKind]] = {
    ImageKind.CASE_TRIAGE_PATHWAYS: [ImageKind.RECIDIVIZ_BASE],
}

# Secret Manager secrets holding the shared credential for the StepSecurity PyPI
# registry that uv installs packages from. They exist in recidiviz-staging only;
# see recidiviz/tools/deploy/terraform/stepsecurity-registry.tf.
STEPSECURITY_REGISTRY_USERNAME_SECRET_NAME = (
    "stepsecurity_registry_username"  # nosec B105
)
STEPSECURITY_REGISTRY_PASSWORD_SECRET_NAME = (
    "stepsecurity_registry_password"  # nosec B105
)

# BuildKit secret ids that Dockerfiles mount to read that credential during uv sync.
# Dockerfile, Dockerfile.recidiviz-base, the Makefile docker-build targets, and
# .github/workflows/docker-test.yml spell these out too and must match.
UV_INDEX_USERNAME_DOCKER_SECRET_ID = "uv_index_username"  # nosec B105
UV_INDEX_PASSWORD_DOCKER_SECRET_ID = "uv_index_password"  # nosec B105

# Images whose Dockerfile runs uv sync and so needs the registry credential.
# CASE_TRIAGE_PATHWAYS builds FROM RECIDIVIZ_BASE and installs nothing itself, and
# the Dataflow images install with pip from public PyPI.
IMAGE_KINDS_USING_PYPI_REGISTRY: set[ImageKind] = {
    ImageKind.APP_ENGINE,
    ImageKind.RECIDIVIZ_BASE,
}

RECIDIVIZ_SOURCE_VOLUME = Volume(name="git-source", path="/app/recidiviz/")
