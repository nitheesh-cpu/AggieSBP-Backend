"""Course search by full subject name ("nutrition 300" -> NUTR300)."""

import unittest

from aggiermp.core.subject_names import (
    parse_subject_name_query,
    resolve_subject_name,
    subject_name_search_key,
)

# A slice of the real departments table (id -> title), abbreviations included.
TITLES = {
    "ACCT": "Accounting",
    "AERO": "Aerospace Engineering",
    "AERS": "Aerospace Studies",
    "AGEC": "Agricultural Economics",
    "AGSC": "Agricultural Science",
    "ANSC": "Animal Science",
    "ARTS": "Art",
    "BIOL": "Biology",
    "BUSH": "Geo Bush School of Gov",
    "CSCE": "Computer Sci & Engr",
    "ECEN": "Electrical & Comp Engr",
    "ENGR": "Engineering",
    "ENTC": "Engineering Technology",
    "FSTC": "Food Science & Tech",
    "GENE": "Genetics",
    "GEOG": "Geography",
    "GEOL": "Geology",
    "GEOP": "Geophysics",
    "GEOS": "Geosciences",
    "IDIS": "Industrial Distribution",
    "ISEN": "Indust & Systems Engr",
    "MARE": "Marine Engr Technology",
    "MARR": "Marine Engr Technology",
    "MEEN": "Mechanical Engineering",
    "MMET": "Mfg & Mech Engr Tech",
    "NUTR": "Nutrition",
    "PBSI": "Psyc & Brain Sciences",
    "PETE": "Petroleum Engineering",
    "POLS": "Political Science",
    "PHLT": "Public Health",
    "PHPM": "Public Hlth Pol & Mgmt",
    "VLCS": "Vet Large Animal Clin Sc",
    "WGST": "Women's & Gender Studies",
    "EMPT": None,
}


class SubjectNameSearchKeyTest(unittest.TestCase):
    def key(self, raw):
        return subject_name_search_key(raw, TITLES)

    def test_full_subject_names(self):
        self.assertEqual(self.key("nutrition 300"), "NUTR300")
        self.assertEqual(self.key("geology 101"), "GEOL101")
        self.assertEqual(self.key("genetics 603"), "GENE603")
        self.assertEqual(self.key("Political Science 207"), "POLS207")
        self.assertEqual(self.key("public health 101"), "PHLT101")
        self.assertEqual(self.key("art 150"), "ARTS150")

    def test_spacing_case_order_and_punctuation(self):
        for raw in ["Nutrition 300", "NUTRITION300", "nutrition-300", " nutrition  300 ", "300 nutrition"]:
            with self.subTest(raw=raw):
                self.assertEqual(self.key(raw), "NUTR300")
        self.assertEqual(self.key("women's & gender studies 207"), "WGST207")
        self.assertEqual(self.key("womens and gender studies 207"), "WGST207")

    def test_partial_number_like_code_search(self):
        self.assertEqual(self.key("nutrition 3"), "NUTR3")

    def test_full_names_of_abbreviated_titles(self):
        self.assertEqual(self.key("computer science 121"), "CSCE121")
        self.assertEqual(self.key("electrical engineering 214"), "ECEN214")
        self.assertEqual(self.key("industrial engineering 230"), "ISEN230")
        self.assertEqual(self.key("psychological and brain sciences 107"), "PBSI107")

    def test_unique_partial_names(self):
        self.assertEqual(self.key("petroleum 101"), "PETE101")
        self.assertEqual(self.key("nutri 300"), "NUTR300")
        self.assertEqual(self.key("food science 201"), "FSTC201")
        self.assertEqual(self.key("computer sci 121"), "CSCE121")

    def test_exact_title_beats_longer_titles(self):
        # "Engineering" is also the start of "Engineering Technology".
        self.assertEqual(self.key("engineering 102"), "ENGR102")

    def test_ambiguous_names_do_not_guess(self):
        for raw in [
            "aerospace 201",  # AERO and AERS
            "agricultural 105",  # AGEC and AGSC
            "public 101",  # PHLT and PHPM
            "marine engr technology 101",  # two codes share this title
            "engin 102",  # ENGR and ENTC
            "geo 101",  # too short, and five subjects
        ]:
            with self.subTest(raw=raw):
                self.assertIsNone(self.key(raw))

    def test_abbreviated_competitors_block_partial_names(self):
        for raw in [
            "animal 303",  # Animal Science, but also Vet Large Animal Clin Sc
            "industrial 101",  # Industrial Distribution, but also Indust & Systems Engr
            "mechanical 212",  # Mechanical Engineering, but also Mfg & Mech Engr Tech
            "computer 121",  # Computer Sci & Engr, but also Electrical & Comp Engr
        ]:
            with self.subTest(raw=raw):
                self.assertIsNone(self.key(raw))

    def test_unknown_names_do_not_match(self):
        for raw in ["organic chemistry 1", "underwater basket weaving 101", "zzzz 101"]:
            with self.subTest(raw=raw):
                self.assertIsNone(self.key(raw))

    def test_codes_and_shorthand_are_left_to_course_search_key(self):
        for raw in ["gene 603", "nutr 300", "ACCT327", "327 acct", "cs 121", "biology 111", "psychology 107", "calc 151"]:
            with self.subTest(raw=raw):
                self.assertIsNone(self.key(raw))

    def test_needs_a_number(self):
        for raw in ["nutrition", "geology", "", None, "300", "12345", "nutrition 3000", "nutrition 300 lab"]:
            with self.subTest(raw=raw):
                self.assertIsNone(self.key(raw))


class ParseSubjectNameQueryTest(unittest.TestCase):
    def test_parses_words_and_number(self):
        self.assertEqual(parse_subject_name_query("Political Science 207"), (("political", "science"), "207"))
        self.assertEqual(parse_subject_name_query("207 geology"), (("geology",), "207"))

    def test_skips_codes_and_shorthand_without_db(self):
        # parse returning None means get_courses never reads the titles.
        self.assertIsNone(parse_subject_name_query("cs 121"))
        self.assertIsNone(parse_subject_name_query("psyc 107"))
        self.assertIsNone(parse_subject_name_query("calculus"))

    def test_resolve_ignores_real_codes(self):
        self.assertIsNone(resolve_subject_name(("gene",), TITLES))


if __name__ == "__main__":
    unittest.main()
