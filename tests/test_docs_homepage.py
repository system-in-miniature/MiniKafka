import unittest
from pathlib import Path


class DocumentationHomepageTest(unittest.TestCase):
    def test_homepages_are_language_separated(self) -> None:
        english = Path("docs/index.md").read_text(encoding="utf-8")
        chinese = Path("docs/zh/index.md").read_text(encoding="utf-8")

        self.assertNotRegex(english, r"[\u4e00-\u9fff]")
        self.assertIn("Learning modes", english)
        self.assertIn("学习模式", chinese)
        self.assertNotIn("Learning modes", chinese)

    def test_benchmark_evidence_has_separate_language_entries(self) -> None:
        protocol = Path("bench/PROTOCOL.md").read_text(encoding="utf-8")
        chinese_protocol = Path("bench/PROTOCOL.zh-CN.md").read_text(encoding="utf-8")
        chinese_readme = Path("README.zh-CN.md").read_text(encoding="utf-8")

        self.assertNotRegex(protocol, r"[\u4e00-\u9fff]")
        self.assertIn("方法论基准", chinese_protocol)
        self.assertIn("15.68 倍", chinese_readme)

    def test_final_stage_teaches_the_benchmark_tradeoffs(self) -> None:
        goal = Path("journey/stages/20-domain-closure/goal.md").read_text()

        self.assertIn("15.68x", goal)
        self.assertIn("0.65x", goal)
        self.assertIn("15.68 倍", goal)


if __name__ == "__main__":
    unittest.main()
