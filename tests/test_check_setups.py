"""
Tests for the per-account check setups in chalicelib_smaht/check_setups/.

Each file is the complete check setup for one AWS account and names only that account's envs.
A deployment (or a local run) copies one of them to an untracked check_setup.json with
foursight-resolve-check-setup (from foursight-core).
"""
import json
import os

import pytest

from foursight_core.check_setup_resolver import (
    account_check_setup_files, load_check_setup_file, validate_check_setup_file,
)
from foursight_core.check_utils import CheckHandler


PACKAGE = 'chalicelib_smaht'

# The portal envs declared in each account's global env bucket ('all' means every one of them).
ACCOUNT_ENVS = {
    'smaht-dev': {'smaht-wolf', 'smaht-devtest', 'all'},
    'smaht-prod': {'data', 'staging', 'all'},
}

# chalicelib_smaht checks that an account's file deliberately leaves out. A new check must be added
# to each file or listed here, so it can't silently end up scheduled in only one account.
NOT_SCHEDULED_ANYWHERE = {
    'item_counts_by_type',
    'scale_down_elasticsearch_production',
    'scale_up_elasticsearch_production',
    'secondary_queue_deduplication',
}
LEFT_OUT = {
    'smaht-dev': NOT_SCHEDULED_ANYWHERE | {
        'check_for_new_submissions',
        'check_long_running_ec2s',
        'check_submitted_md5',
        'check_suggested_enum_values',
        'check_tissue_sample_properties',
        'md5run_status',
        'prepare_pub_metadata',
        'sync_tpc_tissue_sample_metadata',
        'untagged_donors_with_released_files',
    },
    'smaht-prod': NOT_SCHEDULED_ANYWHERE,
}

FILES = account_check_setup_files(PACKAGE)


def schedule_envs(check_setup):
    return {env for check in check_setup.values() for schedule in check.get('schedule', {}).values()
            for env in schedule}


def display_envs(check_setup):
    return {env for check in check_setup.values() for env in check.get('display', [])}


@pytest.fixture(scope='module')
def app_checks():
    """Names of the check functions defined in chalicelib_smaht (foursight-core's own checks excluded)."""
    handler = CheckHandler(PACKAGE, PACKAGE, next(iter(FILES.values())), strict_environment=False)
    return {method.__name__
            for module_name in handler.get_module_names()[PACKAGE]
            for method in handler.get_methods_by_deco(handler.import_check_module(PACKAGE, module_name),
                                                      handler.CHECK_DECO)}


def test_one_file_per_account():
    assert set(FILES) == set(ACCOUNT_ENVS)


@pytest.mark.parametrize('name', sorted(ACCOUNT_ENVS))
def test_file_loads_and_has_no_placeholder(name):
    load_check_setup_file(FILES[name])  # rejects '<env-name>' and empty files


@pytest.mark.parametrize('name', sorted(ACCOUNT_ENVS))
def test_file_names_only_its_own_accounts_envs(name):
    check_setup = load_check_setup_file(FILES[name])
    assert schedule_envs(check_setup) <= ACCOUNT_ENVS[name]
    assert display_envs(check_setup) <= ACCOUNT_ENVS[name]


@pytest.mark.parametrize('name', sorted(ACCOUNT_ENVS))
def test_file_validates(name):
    # Structure, check names and dependencies; env names are checked against the account at deploy time.
    assert validate_check_setup_file(PACKAGE, FILES[name])


@pytest.mark.parametrize('name', sorted(ACCOUNT_ENVS))
def test_every_app_check_is_in_the_file_or_left_out_on_purpose(name, app_checks):
    in_file = set(load_check_setup_file(FILES[name]))
    missing = app_checks - in_file - LEFT_OUT[name]
    assert not missing, f"Add these checks to {os.path.basename(FILES[name])} or to LEFT_OUT[{name!r}]: {missing}"
    stale = LEFT_OUT[name] - (app_checks - in_file)
    assert not stale, f"Remove these from LEFT_OUT[{name!r}] (now in the file, or no longer defined): {stale}"


def test_files_are_formatted_consistently():
    # json.dumps(indent=4) plus a newline, so diffs between the two files stay readable.
    for path in FILES.values():
        with open(path) as fp:
            text = fp.read()
        assert text == json.dumps(json.loads(text), indent=4) + '\n', path
