===============
foursight-smaht
===============

A serverless chalice application to monitor and run tasks on `smaht-portal <https://github.com/smaht-dac/smaht-portal>`_.
Essentially, the app provides an number of endpoints to run checks, fetch results, dynamically create environments to
check, and more.

.. image:: https://readthedocs.org/projects/foursight-cgap/badge/?version=latest
   :target: https://foursight-smaht.readthedocs.io/en/latest/?badge=latest
   :alt: Documentation Status

Beta version
------------

Foursight-smaht is under active development and features will likely change.


Check setups
------------

Which checks run where is set per AWS account in ``chalicelib_smaht/check_setups/``:
``smaht-dev.json`` (smaht-wolf, smaht-devtest) and ``smaht-prod.json`` (data, staging).
Each is complete and names its account's envs literally. Deployment copies the configured file
to an untracked ``check_setup.json``; for ``chalice local`` run ``make check-setup NAME=smaht-dev``
(or ``FILE=path/to/test.json`` to try an alternate file).


Documentation
--------------

For more details, see `Foursight-smaht documentation <https://foursight-smaht.readthedocs.io/en/latest/>`_.
