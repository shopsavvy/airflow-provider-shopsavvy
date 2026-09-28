"""
Provider metadata must validate against the installed Airflow's schema and be
discoverable through the ``apache_airflow_provider`` entry point.

Airflow 3 validates every installed provider's metadata while ``import airflow``
initialises its configuration, so an invalid dict here breaks the entire
Airflow installation, not just this provider.
"""

import importlib
import importlib.metadata
import json
import os

import jsonschema

import airflow
from shopsavvy_provider import get_provider_info


def _schema():
    path = os.path.join(os.path.dirname(airflow.__file__), "provider_info.schema.json")
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def test_provider_info_validates_against_installed_airflow_schema():
    jsonschema.validate(get_provider_info(), _schema())


def test_entry_point_resolves_to_get_provider_info():
    eps = importlib.metadata.entry_points(group="apache_airflow_provider")
    ours = [ep for ep in eps if ep.value.startswith("shopsavvy_provider")]
    assert len(ours) == 1
    assert ours[0].load() is get_provider_info


def test_every_listed_module_imports():
    info = get_provider_info()
    for key in ("hooks", "operators", "sensors"):
        for group in info[key]:
            for module in group["python-modules"]:
                importlib.import_module(module)


def test_connection_type_hook_class_matches_hook():
    from shopsavvy_provider.hooks.shopsavvy import ShopSavvyHook

    (conn_type,) = get_provider_info()["connection-types"]
    module, _, cls = conn_type["hook-class-name"].rpartition(".")
    assert getattr(importlib.import_module(module), cls) is ShopSavvyHook
    assert conn_type["connection-type"] == ShopSavvyHook.conn_type


def test_providers_manager_discovers_provider_and_hook():
    from airflow.providers_manager import ProvidersManager

    pm = ProvidersManager()
    assert "airflow-provider-shopsavvy" in pm.providers

    try:  # Airflow 3 resolves hooks through the Task SDK runtime manager
        from airflow.sdk.providers_manager_runtime import ProvidersManagerTaskRuntime

        hook_registry = ProvidersManagerTaskRuntime()
    except ImportError:  # Airflow 2.x
        hook_registry = pm
    hook_registry.initialize_providers_hooks()
    hook_info = hook_registry.hooks.get("shopsavvy")
    assert hook_info is not None
    assert hook_info.hook_class_name == "shopsavvy_provider.hooks.shopsavvy.ShopSavvyHook"
    assert hook_info.package_name == "airflow-provider-shopsavvy"
