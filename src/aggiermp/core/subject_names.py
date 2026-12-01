"""Course search by full subject name: "nutrition 300" -> "NUTR300".

Kept apart from ``core/subjects.py`` on purpose: any byte change there resets
``MATCHING_VERSION`` and starts the professor cache cold (D-017, G-014).

Subject titles come from the ``departments`` table (``id``, ``title``), e.g.
``NUTR`` -> ``"Nutrition"``. Many titles are registrar abbreviations
("Computer Sci & Engr"), so a short hand-kept list covers the common full
names those miss. A name that fits a few subjects searches all of them
("aerospace 201" finds AERO 201 and AERS 201); one that fits more than
``MAX_SUBJECTS`` resolves to nothing and the search behaves as before.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

from .subjects import RENAMED_SUBJECTS, SUBJECT_ALIASES, current_subject

# Full names students type whose registrar title is abbreviated or different.
# Keys are normalized (lowercase, "&" -> "and", no punctuation).
SUBJECT_NAME_ALIASES: dict[str, str] = {
    "computer science": "CSCE",
    "computer science and engineering": "CSCE",
    "electrical engineering": "ECEN",
    "electrical and computer engineering": "ECEN",
    "industrial engineering": "ISEN",
    "industrial and systems engineering": "ISEN",
    "materials science": "MSEN",
    "materials science and engineering": "MSEN",
    "architectural engineering": "AREN",
    "environmental engineering": "EVEN",
    "biological and agricultural engineering": "BAEN",
    "psychological and brain sciences": "PBSI",
    "management information systems": "ISTM",
    "human development and family sciences": "HDFS",
    "human development and family science": "HDFS",
    "recreation park and tourism sciences": "RPTS",
    "wildlife and fisheries sciences": "WFSC",
    "supply chain management": "SCMT",
    "horticulture": "HORT",
    "theater": "THEA",
}

# A name that fits more subjects than this is too broad to search
# ("public 101", "marine 101"); it resolves to nothing.
MAX_SUBJECTS = 3

# A partial name ("animal" for Animal Science) needs at least this many
# letters, so "geo" or "bio" never spread across many subjects.
_MIN_PARTIAL_LENGTH = 4

_TOKEN = re.compile(r"[a-z]+|\d+")
_FILLER = {"and", "of", "the"}


def _words(text: str | None) -> list[str]:
    cleaned = (text or "").lower().replace("'", "").replace("’", "")
    return _TOKEN.findall(cleaned.replace("&", " and "))


def parse_subject_name_query(raw: str | None) -> tuple[tuple[str, ...], str] | None:
    """Split "nutrition 300" into ``(("nutrition",), "300")``.

    Accepts the number last (1-3 digits, like code searches) or first (exactly
    3 digits, "300 nutrition"). Returns ``None`` for anything else, and when
    the letters are already a subject code or a known shorthand ("acct 327",
    "cs 121", "biology 111"), which ``course_search_key`` handles.
    """
    tokens = _words(raw)
    if len(tokens) < 2:
        return None
    if tokens[-1].isdigit() and len(tokens[-1]) <= 3:
        name, number = tokens[:-1], tokens[-1]
    elif tokens[0].isdigit() and len(tokens[0]) == 3:
        name, number = tokens[1:], tokens[0]
    else:
        return None
    if not name or any(word.isdigit() for word in name):
        return None
    compact = "".join(name).upper()
    if compact in SUBJECT_ALIASES or compact in RENAMED_SUBJECTS:
        return None
    return tuple(name), number


def resolve_subject_names(
    name: tuple[str, ...], subject_titles: Mapping[str, str | None]
) -> list[str]:
    """Map a subject name to the subject codes it fits (sorted, at most ``MAX_SUBJECTS``).

    Tries, in order: the exact registrar title ("geology"; two subjects can
    share one), the hand-kept full names ("computer science"), then a partial
    name. A partial name must start at least one title ("food" -> Food
    Science & Tech; the last word may be cut short), and it also brings in
    every title it loosely fits, abbreviations included: "industrial" starts
    "Industrial Distribution" and fits ISEN "Indust & Systems Engr", so both
    are searched. Too many fits, or none, gives ``[]``.
    """
    subjects = {code.upper(): _words(title) for code, title in subject_titles.items()}
    if "".join(name).upper() in subjects:
        return []  # a real code; the normal code search handles it
    query = list(name)

    exact = {code for code, title in subjects.items() if title == query}
    if exact:
        return _bounded(exact)

    alias = SUBJECT_NAME_ALIASES.get(" ".join(query))
    if alias:
        return [alias] if alias in subjects else []

    if len("".join(query)) < _MIN_PARTIAL_LENGTH:
        return []
    starts = {
        code
        for code, title in subjects.items()
        if len(title) >= len(query)
        and title[: len(query) - 1] == query[:-1]
        and title[len(query) - 1].startswith(query[-1])
    }
    if not starts:
        return []
    loose = {code for code, title in subjects.items() if _loosely_contains(title, query)}
    return _bounded(starts | loose)


def _bounded(codes: set[str]) -> list[str]:
    return sorted(codes) if len(codes) <= MAX_SUBJECTS else []


def _loosely_contains(title: list[str], query: list[str]) -> bool:
    """Every query word starts a title word, or a title abbreviation starts it."""
    return all(
        any(
            t.startswith(word) or (len(t) >= 3 and t not in _FILLER and word.startswith(t))
            for t in title
        )
        for word in query
    )


def subject_name_search_keys(
    raw: str | None, subject_titles: Mapping[str, str | None]
) -> list[str]:
    """``"nutrition 300"`` -> ``["NUTR300"]``; ``[]`` when the name does not resolve."""
    parsed = parse_subject_name_query(raw)
    if not parsed:
        return []
    name, number = parsed
    subjects = {current_subject(code) for code in resolve_subject_names(name, subject_titles)}
    return [subject + number for subject in sorted(subjects)]
