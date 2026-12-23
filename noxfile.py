import nox

# use uv as the virtualenv backend
nox.options.default_venv_backend = "uv"
nox.options.sessions = ["tests", "tests_legacy"]


@nox.session(python=["3.10", "3.11", "3.12", "3.13", "3.14"])
def tests(session: nox.Session) -> None:
    """Run linting, formatting, typechecking, and tests for each Python version."""
    session.install("-e", ".[test]")
    session.run("ruff", "check", "oxalis", "tests")
    session.run("ruff", "format", "--check", "oxalis", "tests")
    session.run("mypy", "--ignore-missing-imports", "oxalis")
    session.run("pytest", "--cov=oxalis", "tests/", *session.posargs)


@nox.session(python="3.10")
def tests_legacy(session: nox.Session) -> None:
    """Run tests against the oldest supported dependencies."""
    session.install(
        "-e",
        ".[test]",
        "aio-pika==9.4.0",
        "aiokafka==0.10.0",
        "croniter==1.3.5",
        "redis==4.5.1",
        "setuptools<81",  # old aio-pika releases may import pkg_resources
    )
    session.run("pytest", "tests/", *session.posargs)
