PY = .venv/bin/python
.PHONY: setup run test watch publish backup
setup:
	python3 -m venv .venv
	$(PY) -m pip install -r requirements.lock
	@test -f "$${DATA_DIR:-data}/access.json" || $(PY) -m app.keys
run:
	$(PY) -m app.server
test:
	$(PY) -m unittest -v
watch:
	$(PY) -m examples.client watch $(or $(CHANNEL),demo)
publish:
	$(PY) -m examples.client publish $(or $(CHANNEL),demo)
backup:
	$(PY) -m app.backup

.PHONY: new
export NAME
new:
	bash deploy/new-project.sh "$$NAME"
