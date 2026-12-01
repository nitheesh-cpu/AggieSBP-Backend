"""Course search by full subject name: "nutrition 300" -> "NUTR300".

Kept apart from ``core/subjects.py`` on purpose: any byte change there resets
``MATCHING_VERSION`` and starts the professor cache cold (D-017, G-014).

Subject titles come from the ``departments`` table (``id``, ``title``), e.g.
``NUTR`` -> ``"Nutrition"``. Many titles are registrar abbreviations
("Computer Sci & Engr"), so a short hand-kept list covers the common full
names those miss. A name only resolves when it points at exactly one
subject; anything ambiguous gives ``None`` and the search behaves as before.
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

# A partial name ("animal" for Animal Science) needs at least this many
# letters, so "geo" or "bio" never guess between several subjects.
_MIN_PARTIAL_LENGTH = 4

_TOKEN = re.compile(r"[a-z]+|\d+")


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


def resolve_subject_name(
    name: tuple[str, ...], subject_titles: Mapping[str, str | None]
) -> str | None:
    """Map a subject name to its code, or ``None`` unless exactly one fits.

    Tries, in order: the exact registrar title ("geology"), the hand-kept full
    names ("computer science"), then a partial name that starts exactly one
    title ("animal" -> Animal Science, "mechanical" -> Mechanical
    Engineering). The last word of a partial name may itself be cut short.
    """
    subjects = {code.upper(): _words(title) for code, title in subject_titles.items()}
    if "".join(name).upper() in subjects:
        return None  # a real code; the normal code search handles it
    query = list(name)

    exact = {code for code, title in subjects.items() if title == query}
    if exact:
        return exact.pop() if len(exact) == 1 else None

    alias = SUBJECT_NAME_ALIASES.get(" ".join(query))
    if alias:
        return alias if alias in subjects else None

    if len("".join(query)) < _MIN_PARTIAL_LENGTH:
        return None
    partial = {
        code
        for code, title in subjects.items()
        if len(title) >= len(query)
        and title[: len(query) - 1] == query[:-1]
        and title[len(query) - 1].startswith(query[-1])
    }
    if len(partial) != 1:
        return None
    # Titles are often abbreviated, so a competitor can hide anywhere in
    # another title: "industrial" starts only "Industrial Distribution" but
    # also fits ISEN "Indust & Systems Engr". Any such second fit -> no match.
    loose = {code for code, title in subjects.items() if _loosely_contains(title, query)}
    return partial.pop() if loose == partial else None


def _loosely_contains(title: list[str], query: list[str]) -> bool:
    """Every query word starts a title word, or a title abbreviation starts it."""
    return all(
        any(
            t.startswith(word) or (len(t) >= 3 and t not in _FILLER and word.startswith(t))
            for t in title
        )
        for word in query
    )


_FILLER = {"and", "of", "the"}


def subject_name_search_key(
    raw: str | None, subject_titles: Mapping[str, str | None]
) -> str | None:
    """``"nutrition 300"`` -> ``"NUTR300"``; ``None`` when the name does not resolve."""
    parsed = parse_subject_name_query(raw)
    if not parsed:
        return None
    name, number = parsed
    subject = resolve_subject_name(name, subject_titles)
    return current_subject(subject) + number if subject else None
