import os
import shutil
import subprocess
from pathlib import Path

import pytest

HOOK = Path(__file__).resolve().parents[1] / ".githooks" / "commit-msg"
SUBJECT = "Change the tests\n\n"
CHECKED = "Checked: pytest\n"
CO_AUTHOR = "Co-Authored-By: Test Agent <agent@example.invalid>\n"
TWO_TESTS = "def test_kept():\n    assert True\n\n\ndef test_dropped():\n    assert True\n"


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    """A commit hook exports GIT_DIR and GIT_INDEX_FILE, which would point these commands at the real repo."""
    return subprocess.run(
        ["git", "-c", "user.name=test", "-c", "user.email=test@example.invalid", "-c", "core.autocrlf=false", *args],
        cwd=repo,
        env={name: value for name, value in os.environ.items() if not name.startswith("GIT_")},
        capture_output=True,
        text=True,
        check=False,
    )


def _commit(repo: Path, message: str) -> bool:
    message_file = repo.parent / "message.txt"
    message_file.write_text(message, encoding="utf-8", newline="\n")
    return _git(repo, "commit", "--quiet", "--allow-empty", "-F", str(message_file)).returncode == 0


def _commit_count(repo: Path) -> int:
    counted = _git(repo, "rev-list", "--count", "HEAD")
    return int(counted.stdout) if counted.returncode == 0 else 0


def _write_tests(repo: Path, source: str) -> None:
    (repo / "tests").mkdir(exist_ok=True)
    (repo / "tests" / "test_example.py").write_text(source, encoding="utf-8", newline="\n")
    assert _git(repo, "add", "tests").returncode == 0


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    assert _git(repo, "init", "--quiet").returncode == 0
    hooks = repo / ".git" / "hooks"
    hooks.mkdir(exist_ok=True)
    shutil.copy(HOOK, hooks / "commit-msg")
    (hooks / "commit-msg").chmod(0o755)
    assert _git(repo, "config", "core.hooksPath", hooks.as_posix()).returncode == 0
    return repo


@pytest.fixture
def repo_with_two_tests(repo: Path) -> Path:
    _write_tests(repo, TWO_TESTS)
    assert _commit(repo, SUBJECT + CHECKED + CO_AUTHOR)
    return repo


def test_a_message_needs_both_a_checked_line_and_a_co_author_line(repo: Path):
    assert not _commit(repo, SUBJECT + CO_AUTHOR)
    assert not _commit(repo, SUBJECT + CHECKED)
    assert _commit_count(repo) == 0

    assert _commit(repo, SUBJECT + CHECKED + CO_AUTHOR)
    assert _commit_count(repo) == 1


def test_deleting_a_test_is_refused_until_the_message_names_it(repo_with_two_tests: Path):
    _write_tests(repo_with_two_tests, TWO_TESTS.replace("\n\ndef test_dropped():\n    assert True\n", ""))

    assert not _commit(repo_with_two_tests, SUBJECT + CHECKED + CO_AUTHOR)
    assert _commit_count(repo_with_two_tests) == 1

    assert _commit(repo_with_two_tests, SUBJECT + "Removes test_dropped: covered elsewhere.\n\n" + CHECKED + CO_AUTHOR)
    assert _commit_count(repo_with_two_tests) == 2


def test_renaming_a_test_is_refused_until_the_message_names_the_old_name(repo_with_two_tests: Path):
    _write_tests(repo_with_two_tests, TWO_TESTS.replace("test_dropped", "test_renamed"))

    assert not _commit(repo_with_two_tests, SUBJECT + "Adds test_renamed.\n\n" + CHECKED + CO_AUTHOR)
    assert _commit_count(repo_with_two_tests) == 1

    assert _commit(repo_with_two_tests, SUBJECT + "Renames test_dropped to test_renamed.\n\n" + CHECKED + CO_AUTHOR)
    assert _commit_count(repo_with_two_tests) == 2


def test_a_merge_commit_is_not_checked(repo_with_two_tests: Path):
    main_branch = _git(repo_with_two_tests, "symbolic-ref", "--short", "HEAD").stdout.strip()
    assert _git(repo_with_two_tests, "checkout", "--quiet", "-b", "side").returncode == 0
    _write_tests(repo_with_two_tests, TWO_TESTS.replace("\n\ndef test_dropped():\n    assert True\n", ""))
    assert _commit(repo_with_two_tests, SUBJECT + "Removes test_dropped.\n\n" + CHECKED + CO_AUTHOR)
    assert _git(repo_with_two_tests, "checkout", "--quiet", main_branch).returncode == 0

    merged = _git(repo_with_two_tests, "merge", "--quiet", "--no-ff", "-m", "Merge side", "side")

    assert merged.returncode == 0
    parents = _git(repo_with_two_tests, "rev-list", "--parents", "-n", "1", "HEAD").stdout.split()
    assert len(parents) == 3
