"""Words from a chat with an agent, and paths on one machine, do not belong in the code or docs.

A reader has not seen the chat, so "Strategy 1" or "the checkbook" tells them nothing; name what the thing does.
`AGENTS.md` states this rule with examples, so it and this file are the two places the words may appear.
"""

import re
from pathlib import Path

from nfl_lake.platform.vocabulary import load_vocabulary

REPO_DIR = Path(__file__).resolve().parent.parent
CHAT_WORDS = re.compile(
    r"(?<![a-z])(?:strategy|option|tier|stage)s?[\s_]+[0-9a-c](?![a-z0-9])|checkbook", re.IGNORECASE
)
MACHINE_PATHS = re.compile(r"file:///|\b[A-Za-z]:[\\/]Users[\\/]|/c/Users/", re.IGNORECASE)
RETIRED_TERMS = re.compile(
    "|".join(rule.pattern for rule in load_vocabulary().retired_terms),
    re.IGNORECASE,
)
CHECKED_FILES = (
    "*.md",
    "docs/*.md",
    ".agents/skills/*/*.md",
    ".claude/skills/*/*.md",
    "catalog/*.yml",
    "nfl_lake/**/*.py",
    "scripts/*.ps1",
    "tests/**/*.py",
    "pyproject.toml",
    ".githooks/*",
)
WHERE_THE_RULE_LIVES = {"AGENTS.md", Path(__file__).name}
RETIRED_TERM_DEFINITIONS = {"vocabulary.yml"}


def find_forbidden_terms(text: str, *, include_retired: bool = True) -> list[tuple[int, str]]:
    """Every (line, word) that names something from a chat, a local path, or a retired domain term."""
    patterns = (CHAT_WORDS, MACHINE_PATHS, RETIRED_TERMS) if include_retired else (CHAT_WORDS, MACHINE_PATHS)
    return [
        (line_number, match.group(0))
        for line_number, line in enumerate(text.splitlines(), start=1)
        for pattern in patterns
        for match in pattern.finditer(line)
    ]


def test_code_and_docs_name_what_things_do():
    checked_paths = sorted({path for pattern in CHECKED_FILES for path in REPO_DIR.glob(pattern)})
    findings = [
        f"{path.relative_to(REPO_DIR).as_posix()}:{line_number}: {word}"
        for path in checked_paths
        if path.is_file() and path.name not in WHERE_THE_RULE_LIVES
        for line_number, word in find_forbidden_terms(
            path.read_text(encoding="utf-8"),
            include_retired=path.name not in RETIRED_TERM_DEFINITIONS,
        )
    ]
    assert not findings, "\n" + "\n".join(findings)


def test_each_kind_of_word_is_noticed():
    text = (
        "Strategy 1 checks\nthe checkbook\nStage 4 tables\n"
        "test_when_a_tier_2_check_fails\nsee file:///C:/x\nC:\\Users\\me\n"
        "read clean_state.json\nhome_win_prob_novig"
    )
    assert [line_number for line_number, _ in find_forbidden_terms(text)] == [1, 2, 3, 4, 5, 6, 7, 8]
