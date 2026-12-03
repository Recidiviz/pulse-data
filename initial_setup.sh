#!/usr/bin/env bash

# Verify uv is installed and meets minimum version
MIN_UV_VERSION="0.11.8"
if ! command -v uv &> /dev/null; then
  echo "ERROR: uv is not installed."
  echo "Install uv: brew install uv"
  echo "  or: curl -LsSf https://astral.sh/uv/install.sh | sh"
  exit 1
fi

CURRENT_UV_VERSION=$(uv --version | awk '{print $2}')
if [ "$(printf '%s\n' "$MIN_UV_VERSION" "$CURRENT_UV_VERSION" | sort -V | head -n1)" != "$MIN_UV_VERSION" ]; then
  echo "ERROR: uv version $CURRENT_UV_VERSION is too old. Minimum required: $MIN_UV_VERSION"
  echo "Upgrade with: uv self update"
  echo "  or: brew upgrade uv"
  exit 1
fi

echo "Found uv $CURRENT_UV_VERSION, using uv for dependency management."

# uv installs packages through StepSecurity's PyPI registry (see [[tool.uv.index]]
# in pyproject.toml), which needs a shared credential stored in Secret Manager.
# Fetch it and save it to uv's credential store. Re-run this script after the
# credential is rotated.
STEPSECURITY_REGISTRY_HOST="registry.stepsecurity.io"
STEPSECURITY_REGISTRY_SECRETS_PROJECT="recidiviz-staging"
if ! command -v gcloud &> /dev/null; then
  echo "ERROR: gcloud is not installed. It is needed to fetch the package registry credential."
  echo "Install it from https://cloud.google.com/sdk/docs/install, run 'gcloud auth login', then rerun this script."
  exit 1
fi
if [ -z "$(gcloud auth list --filter=status:ACTIVE --format='value(account)' 2> /dev/null)" ]; then
  echo "ERROR: gcloud has no active account. Run 'gcloud auth login', then rerun this script."
  exit 1
fi
echo "Fetching the StepSecurity package registry credential from Secret Manager..."
if ! STEPSECURITY_REGISTRY_USERNAME=$(gcloud secrets versions access latest \
    --project="$STEPSECURITY_REGISTRY_SECRETS_PROJECT" \
    --secret=stepsecurity_registry_username); then
  echo "ERROR: Could not read secret [stepsecurity_registry_username] in project [$STEPSECURITY_REGISTRY_SECRETS_PROJECT]."
  echo "Access comes from membership in s-engineering@recidiviz.org; ask in #eng if you need to be added."
  exit 1
fi
# StepSecurity attributes each request to the machine that made it when the
# password ends in ::<identifier>. Developer machines use dev:<serial number>.
# Macs report a hardware serial number; other machines fall back to their
# hostname.
if uname -a | grep --quiet --ignore-case darwin; then
  STEPSECURITY_DEVICE_ID=$(ioreg -rd1 -c IOPlatformExpertDevice \
    | awk -F'"' '/IOPlatformSerialNumber/ {print $4}')
else
  STEPSECURITY_DEVICE_ID=$(hostname)
fi
if [ -z "$STEPSECURITY_DEVICE_ID" ]; then
  echo "ERROR: Could not determine a device identifier for the StepSecurity registry credential."
  echo "On a Mac, check that 'ioreg -rd1 -c IOPlatformExpertDevice' prints an IOPlatformSerialNumber; elsewhere, check that 'hostname' prints a name. Then rerun this script."
  exit 1
fi
# Pipe the password straight into uv so it never lands in a shell variable,
# argv, or terminal output. pipefail makes a failed gcloud read fail the step
# instead of storing an empty password.
if ! (set -o pipefail; { gcloud secrets versions access latest \
    --project="$STEPSECURITY_REGISTRY_SECRETS_PROJECT" \
    --secret=stepsecurity_registry_password \
    | tr -d '\n' && printf '::dev:%s' "$STEPSECURITY_DEVICE_ID"; } \
    | uv auth login "$STEPSECURITY_REGISTRY_HOST" \
      --username "$STEPSECURITY_REGISTRY_USERNAME" --password -); then
  echo "ERROR: Could not store the StepSecurity registry credential with 'uv auth login'."
  echo "Check that you can read secret [stepsecurity_registry_password] in project [$STEPSECURITY_REGISTRY_SECRETS_PROJECT]."
  exit 1
fi

# The Debian VMs on GCP already have cmake and
# MacOS openssl is fussy, so we only run this
# on Macs.
if uname -a | grep --ignore-case darwin
then

  echo "Running MacOS specific installation of cmake."

  # Ensure openssl is linked properly
  export LDFLAGS="-L/usr/local/opt/openssl/lib"
  export CPPFLAGS="-I/usr/local/opt/openssl/include"

  # Install cmake to avoid qdldl build error: 'RuntimeError: CMake must be
  # installed to build qdldl'
  brew install cmake

else
  echo "Not running on MacOS. Skipping cmake install."
fi


# Add hooks
cp -R githooks/ .git/hooks/
chmod +x .git/hooks/*

# Set git blame to ignore noisy commits
git config blame.ignoreRevsFile .git-blame-ignore-revs


# Sync dependencies
echo "Syncing dependencies with uv..."
uv sync --all-extras

# Install pre-commit hooks
echo "Installing pre-commit hooks..."
uv run pre-commit install --overwrite

echo ""
echo "Setup complete!"
echo "You can run commands with: uv run <command>"
echo "Or activate the environment with: source .venv/bin/activate"
