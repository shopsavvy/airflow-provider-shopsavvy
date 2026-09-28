#!/usr/bin/env bash
# test.sh — Run the airflow-provider-shopsavvy test suite against a real Airflow.
#
# Usage:
#   bash test.sh                          # Airflow 2.11.2 (default)
#   AIRFLOW_VERSION=3.3.2 bash test.sh    # any Airflow release with a constraints file
#   bash test.sh -k hook                  # extra args are passed to pytest
#
# Creates .venv-test/ (gitignored) and installs Airflow with the official
# constraints file for the current Python, then this package with [test].

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_DIR="${SCRIPT_DIR}/.venv-test"
AIRFLOW_VERSION="${AIRFLOW_VERSION:-2.11.2}"

echo "==> Setting up test environment in ${VENV_DIR}"
if [ ! -d "${VENV_DIR}" ]; then
  python3 -m venv "${VENV_DIR}"
fi
# shellcheck source=/dev/null
source "${VENV_DIR}/bin/activate"

PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

echo "==> Installing apache-airflow==${AIRFLOW_VERSION} (constraints for Python ${PYTHON_VERSION})"
pip install --quiet --upgrade pip
pip install --quiet "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
pip install --quiet -e "${SCRIPT_DIR}[test]"

# Keep Airflow's config/metadata out of ~/airflow.
export AIRFLOW_HOME="${VENV_DIR}/airflow-home"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

echo "==> Running tests"
cd "${SCRIPT_DIR}"
pytest tests/ "$@"
