===============
foursight-smaht
===============


----------
Change Log
----------

0.10.0
======
* Replace the ``<env-name>`` template ``chalicelib_smaht/check_setup.json`` and its ``-local`` /
  ``-smaht-wolf`` variants with one complete, tracked check setup per AWS account:

  * ``chalicelib_smaht/check_setups/smaht-dev.json`` (envs ``smaht-wolf`` and ``smaht-devtest``):
    the setup deployed on smaht-wolf, with ``display`` set to ``smaht-wolf`` (was a leftover
    ``staging``) and manual-only checks on ``all``, so they can also be run on ``smaht-devtest``.
    No checks run automatically on ``smaht-devtest``; opt a check in with a ``smaht-devtest`` entry.
  * ``chalicelib_smaht/check_setups/smaht-prod.json`` (envs ``data`` and ``staging``): the setup
    deployed on smaht-prod, plus ``check_suggested_enum_values``.

  A deployment (4dn-cloud-infra) or ``make check-setup`` (for ``chalice local``) copies the chosen
  file to an untracked ``check_setup.json`` with foursight-core's ``foursight-resolve-check-setup``.
* Add ``make check-setup [NAME=smaht-dev | FILE=path]``, writing ``chalicelib_local/check_setup.json``
  (now gitignored). ``FILE`` uses an alternate file for testing. Without either, it uses
  ``FOURSIGHT_CHECK_SETUP_NAME``.
* Add ``tests/test_check_setups.py``: each file validates, names only its own account's envs, and
  lists every chalicelib_smaht check unless it is in that file's ``LEFT_OUT`` set.
* Remove the unused ``vars.CHECK_SETUP_FILE``.
* Require foursight-core 5.11.0 (``check_setup_resolver``); temporarily pinned to the PR commit.


0.9.9
======
* Add ``check_suggested_enum_values`` audit check (ported from Fourfront foursight, without the unused action):
  reports values of ``suggested_enum`` fields that are not in the suggested list, per concrete item type.
  Unlike the Fourfront version, it finds new values in array fields that also contain suggested values,
  skips abstract types to avoid double-reporting, and supports nested fields at any depth.
  Scheduled weekly (``monday_checks``).


0.9.8
======
* Publication metadata (prepare_pub_metadata / update_pub_metadata) fixes:
  - Drop Crossref JATS "Abstract" / "Graphical Abstract" labels and figure elements and bioRxiv label artifacts from abstracts (prose is preserved); join all PubMed AbstractText sections
  - Skip the PubMed fetch when no PMID is found
  - Keep existing previous_repository_urls and move removed repository_urls into it; a DOI change with no new URLs now clears repository_urls and pubmed_id explicitly
  - A source lacking a value no longer produces a clear; unchanged publications are reported as such instead of queuing an empty patch
  - The update action re-fetches each publication and skips patches (and creates for DOIs that now exist) if the item changed since the check
  - A DOI change records the old DOI in Publication.previous_dois, which is now deployed in smaht-portal and written unconditionally


0.9.7
======
* Update lock file to use updated version of foursight-core (^5.10.5) and awscli (^1.46.1) to fix security vulnerabilities.


0.9.6
======
* Extend TPC tissue sample metadata sync (sync_tpc_tissue_sample_metadata check) to handle core_size field:
  - Copy core_size from TPC sample to GCC sample when GCC lacks the field
  - When both samples have core_size and values match, no action needed
  - When both samples have core_size and values differ, emit warning in check output and exclude sample from patching entirely
  - Add comprehensive test coverage for core_size logic and existing field behavior preservation


0.9.5
======
* pull in latest foursight-core 5.10.2 - to fix bug with manual check execution in UI

0.9.4
======
* update python version requirement to >=3.10,<3.13
* update foursight-core and dcicutils dependencies to latest versions (5.10.1 and 8.19.0 respectively)
* update lock file to reflect new dependencies
  

0.9.3
======
* update the publication fetch check to handle newly registered preprint DOI prefix (10.64898) for bio/medrxiv preprints
* add handling for SSRN preprints (10.2139) in publication fetch check, which are resolved via CrossRef but have no bio/medrxiv landing page
* fix 2 latent bugs in publication fetch check that could cause some preprint fetches to fail:
  - if a request to biorxiv failed with an exception and the fall through to medrxiv was not attempted 
  - a comparison of biorxiv to bioRxiv was made case insensitive


0.9.2
======
* Add new check and action to transfer some properties from TPC-submitted tissue samples to matching GCC/TTD-submitted tissue samples (matched by external_id) and add a tag to indicate the sync has been done.


0.9.1
======
* Add publication fetch check to check_setup.json - with manual 'schedule'


0.8.20
======
* Update pyproject.toml to include update to foursight-core with security fixes.
* Note the version bump was out of order and going back up to 0.9.x going forward.


0.9.0
======

* New check and action for fetching metadata for publications given a doi.
* action will post or patch the metadata to the portal


0.8.18
======
* Increase limits of lifecycle status checks.


0.8.17
======
* Update the sample_consistency_check to ensure that all GCC samples have a corresponding TPC sample with matching external_id.
* and report these cases as well as when multiple GCC samples correspond to one TPC sample.
* and still check for consistent properties between matching samples - (only a few key properties for now).

0.8.16
=========
* Adjust schedule for md5run_status check in check_setup.json to hourly_checks until issue with 30_min check schedule is resolved.

0.8.15
=========
* Add 30 min schedule to check_schedules.py
* Update check_setup.json to include higher max_files as default
* bug fix for check_for_new_submissions in audit_checks.py:
  - comparison of numbers was reversed should be last_result_count >= current_result_count
  - added handling for last_result having status CHECK_ERROR
* string formatting bug fix for untagged_donors_with_released_files in wrangler_checks.py:


0.8.14
=========
* Bug fixes to a couple of checks that were expected a field that is not present in results from search_metadata
* in audit_checks.py check_submitted_md5: changed content_md5sum to md5sum
* added constatns and used them for CHECK_PASS, CHECK_WARN
* removed depenency on empty indexing queue for md5run_status check in wfr_checks.py
* increase max_files from 50 to 300 for md5run_status check in wfr_checks.py
* adjusted check_setup.json for md5run_status check to run every 30min instead of 15min

0.8.13
=========
* Added check and associated action to checks/wrangler_checks.py `untagged_donors_with_released_files` that looks for donors that have released files but are missing the 'has_released_files' tag, and adds the tag if missing.
* NOTE: added to the Audit Check group in UI for now and scheduled to run daily in `morning_checks` schedule
* action is initially not cued and will need to be run manually


0.8.12
=========
* Added check to checks/audit_checks.py `check_tissue_sample_properties` that is a weekly check of GCC/TTD-submitted tissue samples to make sure they match particular metadata from corresponding TPC-submitted tissue sample item (with a matching external_id)
* Also checks for more than one GCC/TTD-submitted tissue sample corresponding to one TPC-submitted tissue sample, as they should be one-to-one and would indicate a mislabel


0.8.11
======
* Removed tests/checks/helpers/test_wfr_utils.py (just a single import) which was causing tests to fail with:
  ERROR collecting tests/checks/helpers/test_wfr_utils.py
  import file mismatch: imported module 'test_wfr_utils' has
  this __file__ attribute: /Users/dmichaels/repos/foursight-smaht/tests/checks/test_wfr_utils.py
  which is not the same as the test file we want to collect:
  /Users/dmichaels/repos/foursight-smaht/tests/checks/helpers/test_wfr_utils.py


0.8.10
======
* Make sure that files that don't require lifecycle updates receive an updated `s3_lifecycle_last_checked`` property.
* Pull in latest dependencies (especially dcicutils 8.16.6)


0.8.9
=====
* 2024-10-11/dmichaels
* Updated dcicutils version (8.16.1) for vulnerabilities.


0.8.8
=====
* Support for Python 3.12.
* Changed environment names in chalicelib_smaht/check_setup.json to "<env-name>" as they should
  have been as these get expanded on-the-fly in foursight-core/.../check_utils.py/expand_check_setup.


0.8.7
=====
* Bump Tibanna version (secure AMI update)


0.8.6
=====
* Bump Magma version


0.8.5
=====
* Switch to 15min interval for md5


0.8.4
=====
* Increase md5 run frequency


0.8.3
=====
* Adds an audit check intended to run weekly to detect new submission not made by us


0.8.2
=====
* Adds an audit check for submitted md5 consistency


0.8.1
=====
* Use correct envs in md5 check


0.8.0
=====
* Update foursight-core version for UI fixes WRT environment names;
  and changes to local-check-execution script.
* Use fs_env instead of ff_env in pipeline checks


0.7.2
=====
* Run pipeline and lifecycle checks only on data


0.7.1
=====
* Adjust md5 check setup


0.7.0
=====
* Add md5 check
* Add long running EC2 check


0.6.0
=====
* Added update of a gitinfo.json file in GitHub Actions (.github/workflows/main-publish.yml).
* Update foursight-core with fix to Portal Reindex page (to not show initial deploy).


0.5.0
=====
* Add lifecycle management checks



0.4.0
=====
* Minor UI fix to Ingestion page (foursight-core).


0.3.0
=====
* ?


0.2.0
=====

* New Portal Reindex and Redeploy pages; foursight-core 5.1.0.
* Update poetry to 1.4.2.
* Update dcicutils to 8.0.0.


0.1.0
=====

* Update to Python 3.11.
* Removed get_metadata_for_cases_to_clone from wrangler_checks.py (no cases in SMaHT).
* Added local_check_execution.py.

0.0.1
=====

* Update from foursight-cgap base into foursight-smaht
* Remove old, unused checks
* Change identifiers
* Clean up various small issues
* For foursight-cgap CHANGELOG, see that repository
