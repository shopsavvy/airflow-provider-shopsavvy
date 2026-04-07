#!/usr/bin/env bash
# test.sh — Run the airflow-provider-shopsavvy unit tests.
#
# Usage:
#   bash test.sh           # run all tests
#   bash test.sh -v        # verbose output
#   bash test.sh -k hook   # filter by test name
#
# The script installs the package and its dev dependencies into a temporary
# virtual environment so it does not pollute the system Python.  Airflow and
# its dependencies are installed in --no-deps mode to keep the install fast;
# the tests mock the Airflow internals they need so a full Airflow install is
# not required.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_DIR="${SCRIPT_DIR}/.venv-test"

echo "==> Setting up test environment in ${VENV_DIR}"

if [ ! -d "${VENV_DIR}" ]; then
  python3 -m venv "${VENV_DIR}"
fi

# shellcheck source=/dev/null
source "${VENV_DIR}/bin/activate"

echo "==> Installing dependencies"
pip install --quiet --upgrade pip
# Install Airflow core first (constraint file keeps deps manageable)
PYTHON_VERSION="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
AIRFLOW_VERSION="2.8.1"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

pip install --quiet "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}" || \
  pip install --quiet "apache-airflow==${AIRFLOW_VERSION}"

# Install the provider package itself in editable mode with dev extras
pip install --quiet -e "${SCRIPT_DIR}[dev]"

echo "==> Running tests"
pytest "${SCRIPT_DIR}/tests/" "$@"

echo ""
echo "==> All tests passed."
