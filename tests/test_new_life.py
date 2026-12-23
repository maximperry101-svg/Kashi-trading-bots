import unittest
from new_life import annual, rank

class NewLifeScoringTests(unittest.TestCase):
    def setUp(self):
        self.profile = {
            "skills": ["painting", "crew leadership", "estimating"],
            "minimum_annual_salary_usd": 40000
        }

    def test_hourly_pay_is_annualized(self):
        self.assertEqual(annual({"salary_max": 25, "salary_period": "hour"}), 52000)

    def test_housing_and_relevant_skills_increase_score(self):
        basic = {"title": "General associate", "company": "Example"}
        matched = {
            "title": "Painting estimator", "company": "Example",
            "description": "Painting and estimating work", "salary_max": 50000,
            "salary_period": "year", "housing": True, "relocation": True
        }
        base_score, _ = rank(basic, self.profile)
        matched_score, reasons = rank(matched, self.profile)
        self.assertGreater(matched_score, base_score)
        self.assertTrue(any("Housing" in reason for reason in reasons))

if __name__ == "__main__":
    unittest.main()
