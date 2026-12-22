# JARVIS fixture repository

`clio_fx` is a tiny JARVIS repository for the J5 install journey
(`tests/e2e/test_j5_jarvis_install.py`). It needs no compiler and downloads
nothing.

## layout

- `clio_fx/clio_fx/fx_marker/pkg.py`: the `clio_fx.fx_marker` package, laid
  out `<name>/<name>/<package>/pkg.py` as `jarvis repo add` expects.
- `wheel/clio_fx_marker/`: the software the package installs. The journey
  builds it into a wheel and puts it in the package's `wheels/` directory on
  the site, so the wheel is part of the package's reviewed digest.

## what it does

The package declares two install methods: pip, from the local wheel with no
index, and conda. JARVIS asks which to use when both fit the site. Its install
makes a venv, installs the wheel and writes JARVIS's install marker. Its run
calls `clio-fx-marker`, which writes a JSON record of the Python it ran from.

The fixture sites have no conda. The journey puts a stand-in `conda` (it only
exits 1) where JARVIS looks for its own Miniforge, so both methods fit and the
question is asked. JARVIS only checks that the file is executable; the person
picks pip, and conda never runs.

## relay_e2e

`relay_e2e/relay_e2e/step/pkg.py` is the `relay_e2e.step` package the other e2e
journeys run (`tests/e2e/_helpers_package.py`): relay runs JARVIS packages, not
bare commands. It has nothing to install, so it runs on a site with no scheduler
too, where JARVIS builds nothing outside an allocation. Its parameters copy a file
in upper case, write the run's process id to a file, print a line, or wait.

`relay_e2e/relay_e2e/web/pkg.py` is the `relay_e2e.web` service the serve and
worker link journeys run. It also installs nothing. Its `start` serves a page
answering a `token` on the `port` parameter, and starts the page again on the
same port if it exits, until `stop`. Its `progress.py` reports the port as the
service's `web` endpoint once the page is up.
