all: test

version = `poetry version -s`

install:
	poetry install

format:
	poetry run black .
	poetry run isort .

test: install
	poetry run black . --check
	poetry run isort -c .
	poetry run flake8 .
	poetry run mypy --ignore-missing-imports oxalis
	poetry run pytest --cov oxalis --cov-report term-missing

tag: install
	git tag $(version) -m "Release of version $(version)"

pypi_release: install
	poetry build
	poetry publish

github_release:
	git push && git push origin --tags

release: tag github_release pypi_release

clean:
	rm -rf .eggs *.egg-info dist build
