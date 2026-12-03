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
"""Tests for deployment_step_runner"""
import argparse
import unittest

from recidiviz.persistence.database.schema_type import SchemaType
from recidiviz.tests.utils.with_secrets import with_secrets
from recidiviz.tools.deploy.cloud_build.artifact_registry_repository import ImageKind
from recidiviz.tools.deploy.cloud_build.build_configuration import DeploymentContext
from recidiviz.tools.deploy.cloud_build.constants import IMAGE_BUILD_PLATFORMS
from recidiviz.tools.deploy.cloud_build.deployment_stage_runner import (
    AVAILABLE_DEPLOYMENT_STAGES,
)
from recidiviz.tools.deploy.cloud_build.stages.build_images import BuildImages
from recidiviz.tools.deploy.cloud_build.stages.create_terraform_plan import (
    CreateTerraformPlan,
)
from recidiviz.tools.deploy.cloud_build.stages.run_migrations_from_cloud_build import (
    RunMigrations,
)
from recidiviz.tools.deploy.cloud_build.stages.tag_images import TagImages
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override


class DeploymentStepRunnerTest(unittest.TestCase):
    """Test case for ArtifactRegistryRepository"""

    @with_secrets({"operations_cloudsql_instance_id": "123"})
    def test_parse(self) -> None:
        stage_args = {
            CreateTerraformPlan: argparse.Namespace(
                apply=False,
                for_pull_requests=False,
            ),
            BuildImages: argparse.Namespace(
                images=[ImageKind.APP_ENGINE],
                promote=False,
                cache_scope_key="$BRANCH_NAME",
            ),
            TagImages: argparse.Namespace(images=[ImageKind.APP_ENGINE]),
            RunMigrations: argparse.Namespace(schema_types=[SchemaType.OPERATIONS]),
        }

        with local_project_id_override(GCP_PROJECT_STAGING):
            for deployment_stage in AVAILABLE_DEPLOYMENT_STAGES:
                build = deployment_stage().configure_build(
                    DeploymentContext(
                        project_id="test-project",
                        commit_ref="1a2b3c4d",
                        version_tag="v1.0",
                        stage="Stage",
                    ),
                    stage_args.get(deployment_stage, argparse.Namespace()),
                )
                self.assertGreater(len(build.steps), 0)

    def test_multi_arch_build_includes_qemu_and_platform(self) -> None:
        """Multi-arch images (e.g. APP_ENGINE) should include QEMU setup and --platform flag"""
        with local_project_id_override(GCP_PROJECT_STAGING):
            build = BuildImages().configure_build(
                DeploymentContext(
                    project_id="test-project",
                    commit_ref="1a2b3c4d",
                    version_tag="v1.0",
                    stage="Stage",
                ),
                argparse.Namespace(
                    images=[ImageKind.APP_ENGINE], cache_scope_key="$BRANCH_NAME"
                ),
            )
            step_ids = [step.id for step in build.steps]
            self.assertIn("setup-qemu", step_ids)

            # The build step command should contain --platform
            build_step = next(s for s in build.steps if s.id == "build-appengine")
            build_command = " ".join(build_step.args)
            expected_platforms = ",".join(IMAGE_BUILD_PLATFORMS[ImageKind.APP_ENGINE])
            self.assertIn(f"--platform={expected_platforms}", build_command)

    def test_dataflow_build_excludes_qemu_and_platform(self) -> None:
        """Dataflow images should NOT include QEMU setup or --platform flag"""
        with local_project_id_override(GCP_PROJECT_STAGING):
            build = BuildImages().configure_build(
                DeploymentContext(
                    project_id="test-project",
                    commit_ref="1a2b3c4d",
                    version_tag="v1.0",
                    stage="Stage",
                ),
                argparse.Namespace(
                    images=[ImageKind.DATAFLOW], cache_scope_key="$BRANCH_NAME"
                ),
            )
            step_ids = [step.id for step in build.steps]
            self.assertNotIn("setup-qemu", step_ids)

            build_step = next(s for s in build.steps if s.id == "build-dataflow")
            build_command = " ".join(build_step.args)
            self.assertNotIn("arm64", build_command)

    def test_build_command_has_scoped_cache_refs(self) -> None:
        """The emitted buildx command should scope --cache-to/--cache-from by
        the cache_scope_key and include cache-main as a fallback --cache-from.
        The scope key flows in via the step's env (not via direct shell
        interpolation), which prevents command injection from special chars in
        the value."""
        with local_project_id_override(GCP_PROJECT_STAGING):
            build = BuildImages().configure_build(
                DeploymentContext(
                    project_id="test-project",
                    commit_ref="1a2b3c4d",
                    version_tag="v1.0",
                    stage="Stage",
                ),
                argparse.Namespace(
                    images=[ImageKind.APP_ENGINE], cache_scope_key="$BRANCH_NAME"
                ),
            )
            build_step = next(s for s in build.steps if s.id == "build-appengine")
            build_command = " ".join(build_step.args)

            # cache_scope_key flows in via env, not direct interpolation.
            self.assertIn("CACHE_SCOPE_KEY=$BRANCH_NAME", list(build_step.env))
            self.assertIn(
                'SAFE_CACHE_SCOPE_KEY=$$(echo "$$CACHE_SCOPE_KEY" | tr "/." "--")',
                build_command,
            )
            self.assertIn(
                "--cache-to type=registry,"
                "ref=us-docker.pkg.dev/test-project/appengine/build:cache-$${SAFE_CACHE_SCOPE_KEY},mode=max",
                build_command,
            )
            self.assertIn(
                "--cache-from type=registry,"
                "ref=us-docker.pkg.dev/test-project/appengine/build:cache-$${SAFE_CACHE_SCOPE_KEY}",
                build_command,
            )
            self.assertIn(
                "--cache-from type=registry,"
                "ref=us-docker.pkg.dev/test-project/appengine/build:cache-main",
                build_command,
            )

    def test_build_command_tags_by_commit_sha_in_build_repo(self) -> None:
        """The emitted buildx command must tag the image at
        `<repo>/build:<commit_ref>`. `base_deploy_to_staging.sh` polls that
        exact path to detect that the post-commit trigger has finished — tagging
        under `/default:` instead (as a prior regression did) breaks release
        cuts."""
        with local_project_id_override(GCP_PROJECT_STAGING):
            build = BuildImages().configure_build(
                DeploymentContext(
                    project_id="test-project",
                    commit_ref="1a2b3c4d",
                    version_tag="v1.0",
                    stage="Stage",
                ),
                argparse.Namespace(
                    images=[ImageKind.APP_ENGINE], cache_scope_key="$BRANCH_NAME"
                ),
            )
            build_step = next(s for s in build.steps if s.id == "build-appengine")
            build_command = " ".join(build_step.args)
            self.assertIn(
                "--tag=us-docker.pkg.dev/test-project/appengine/build:1a2b3c4d",
                build_command,
            )

    def test_uv_image_build_mounts_registry_credential_secrets(self) -> None:
        with local_project_id_override(GCP_PROJECT_STAGING):
            build = BuildImages().configure_build(
                DeploymentContext(
                    project_id="test-project",
                    commit_ref="1a2b3c4d",
                    version_tag="v1.0",
                    stage="Stage",
                ),
                argparse.Namespace(
                    images=[ImageKind.APP_ENGINE], cache_scope_key="$BRANCH_NAME"
                ),
            )
            build_step = next(s for s in build.steps if s.id == "build-appengine")
            build_command = " ".join(build_step.args)

            self.assertIn(
                "--secret id=uv_index_username,env=_STEPSECURITY_REGISTRY_USERNAME",
                build_command,
            )
            self.assertIn(
                "--secret id=uv_index_password,env=_STEPSECURITY_REGISTRY_PASSWORD",
                build_command,
            )
            self.assertEqual(
                [
                    "_STEPSECURITY_REGISTRY_USERNAME",
                    "_STEPSECURITY_REGISTRY_PASSWORD",
                ],
                list(build_step.secret_env),
            )
            self.assertEqual(
                {
                    "stepsecurity_registry_username": "_STEPSECURITY_REGISTRY_USERNAME",
                    "stepsecurity_registry_password": "_STEPSECURITY_REGISTRY_PASSWORD",
                },
                build.secrets,
            )

    def test_pip_image_build_does_not_request_registry_credential(self) -> None:
        with local_project_id_override(GCP_PROJECT_STAGING):
            build = BuildImages().configure_build(
                DeploymentContext(
                    project_id="test-project",
                    commit_ref="1a2b3c4d",
                    version_tag="v1.0",
                    stage="Stage",
                ),
                argparse.Namespace(
                    images=[ImageKind.DATAFLOW], cache_scope_key="$BRANCH_NAME"
                ),
            )
            build_step = next(s for s in build.steps if s.id == "build-dataflow")

            self.assertNotIn("--secret", " ".join(build_step.args))
            self.assertEqual([], list(build_step.secret_env))
            self.assertEqual({}, build.secrets)

    def test_all_image_kinds_have_build_platforms(self) -> None:
        """Every ImageKind must have an entry in IMAGE_BUILD_PLATFORMS."""
        for image_kind in ImageKind:
            self.assertIn(image_kind, IMAGE_BUILD_PLATFORMS)
