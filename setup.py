"""
setup.py — kept minimal; all metadata lives in pyproject.toml.

The entry_points declaration here registers the provider with Airflow's
auto-discovery mechanism so that connections, hooks, operators, and
sensors appear in the Airflow UI without any additional configuration.
"""

from setuptools import find_packages, setup

setup(
    packages=find_packages(exclude=["tests", "tests.*"]),
    entry_points={
        "apache_airflow_provider": [
            "provider_info=shopsavvy_provider.__init__:get_provider_info",
        ],
    },
)
