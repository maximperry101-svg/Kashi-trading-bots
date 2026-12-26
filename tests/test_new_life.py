import unittest
from new_life import annual, rank, _jobicy_record, _remotive_record

class NewLifeScoringTests(unittest.TestCase):
    def setUp(self):
        self.profile = {
            "skills": ["painting", "crew leadership", "estimating"],
            "minimum_annual_salary_usd": None
        }

    def test_hourly_pay_is_annualized(self):
        self.assertEqual(annual({"salary_max": 25, "salary_period": "hour"}), 52000)

    def test_unknown_pay_period_is_not_misreported_as_annual(self):
        self.assertIsNone(annual({"salary_max": 35, "salary_period": "unknown"}))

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

    def test_remotive_hourly_pay_and_us_eligibility(self):
        job = _remotive_record({
            "id": 1, "title": "Customer Support", "company_name": "Example",
            "salary": "$14-$20 per hour", "description": "Remote customer support",
            "candidate_required_location": "USA"
        })
        self.assertEqual(job["salary_period"], "hour")
        self.assertEqual(annual(job), 41600)
        self.assertTrue(job["remote"])

    def test_jobicy_list_fields_are_normalized(self):
        job = _jobicy_record({
            "id": 2, "jobTitle": "Remote Operations Associate",
            "companyName": "Example", "jobGeo": ["USA"],
            "jobType": ["Full-time"], "jobDescription": "Remote role"
        })
        self.assertEqual(job["location"], "USA")
        self.assertEqual(job["employment_type"], "Full-time")

    def test_jobicy_preserves_housing_and_relocation_signals(self):
        job = _jobicy_record({
            "id": 3, "jobTitle": "Resort Maintenance Technician",
            "companyName": "Example Resort", "jobGeo": ["Colorado"],
            "jobType": ["Full-time"],
            "jobDescription": "Staff housing provided. Relocation assistance available."
        })
        self.assertTrue(job["housing"])
        self.assertTrue(job["relocation"])

if __name__ == "__main__":
    unittest.main()
