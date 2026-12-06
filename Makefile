PYTHON ?= python3
.PHONY: test check-cli
test:
	@mkdir -p .test-tmp
	@trap 'rm -rf .test-tmp' EXIT HUP INT TERM; TMPDIR="$(CURDIR)/.test-tmp" MPLCONFIGDIR="$(CURDIR)/.test-tmp/matplotlib" OPENBLAS_NUM_THREADS=2 $(PYTHON) -m unittest discover -s tests -v
check-cli:
	@$(PYTHON) tools/check_cli.py
