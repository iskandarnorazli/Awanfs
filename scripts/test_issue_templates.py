"""Checks the GitHub issue forms in .github/ISSUE_TEMPLATE (#672).

    python3 scripts/test_issue_templates.py

Each form has `name`, `description` and a `body` list; every element has a known `type`;
every element except markdown has a unique `id` and a `label`; at least one field is
required; dropdowns and checkboxes have options. config.yml turns blank issues off. The bug
form requires the `awanfs --version` line (#649).
"""
import sys
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
TEMPLATES = ROOT / ".github" / "ISSUE_TEMPLATE"
TYPES = {"markdown", "input", "textarea", "dropdown", "checkboxes"}


def form_problems(form) -> list:
    """Problems with one parsed issue form; empty when it follows GitHub's issue-form schema."""
    problems = []
    if not isinstance(form, dict):
        return ["the form is not a mapping"]
    for key in ("name", "description", "body"):
        if not form.get(key):
            problems.append(f"missing {key}")
    body = form.get("body") or []
    if not isinstance(body, list):
        return problems + ["body is not a list"]
    ids, required = set(), 0
    for i, el in enumerate(body):
        t = el.get("type")
        if t not in TYPES:
            problems.append(f"body[{i}]: unknown type {t!r}")
            continue
        attrs = el.get("attributes") or {}
        if t == "markdown":
            if not attrs.get("value"):
                problems.append(f"body[{i}]: markdown without value")
            continue
        eid = el.get("id")
        if not eid:
            problems.append(f"body[{i}]: {t} without id")
        elif eid in ids:
            problems.append(f"body[{i}]: duplicate id {eid!r}")
        else:
            ids.add(eid)
        if not attrs.get("label"):
            problems.append(f"body[{i}]: {t} without label")
        if t in ("dropdown", "checkboxes") and not attrs.get("options"):
            problems.append(f"body[{i}]: {t} without options")
        if (el.get("validations") or {}).get("required") or any(
            isinstance(o, dict) and o.get("required") for o in attrs.get("options") or []
        ):
            required += 1
    if required == 0:
        problems.append("no required field")
    return problems


def load(name: str):
    return yaml.safe_load((TEMPLATES / name).read_text(encoding="utf-8"))


class IssueForms(unittest.TestCase):
    def test_every_form_follows_the_schema(self):
        forms = [p.name for p in TEMPLATES.glob("*.yml") if p.name != "config.yml"]
        self.assertGreaterEqual(len(forms), 2, forms)
        for name in forms:
            self.assertEqual(form_problems(load(name)), [], name)

    def test_a_field_without_an_id_is_refused(self):
        form = {"name": "x", "description": "y", "body": [{"type": "input", "attributes": {"label": "a"}, "validations": {"required": True}}]}
        self.assertEqual(form_problems(form), ["body[0]: input without id"])

    def test_a_duplicate_id_and_no_required_field_are_refused(self):
        el = {"type": "input", "id": "a", "attributes": {"label": "a"}}
        self.assertEqual(form_problems({"name": "x", "description": "y", "body": [el, el]}), ["body[1]: duplicate id 'a'", "no required field"])

    def test_the_bug_form_requires_the_version_line(self):
        version = [el for el in load("bug_report.yml")["body"] if el.get("id") == "version"]
        self.assertEqual(len(version), 1)
        self.assertIn("--version", version[0]["attributes"]["label"])
        self.assertTrue((version[0].get("validations") or {}).get("required"), "the version field must be required")

    def test_blank_issues_are_off_and_questions_go_elsewhere(self):
        cfg = load("config.yml")
        self.assertIs(cfg["blank_issues_enabled"], False)
        urls = " ".join(l["url"] for l in cfg["contact_links"])
        self.assertIn("/discussions", urls)
        self.assertIn("SECURITY.md", urls)


if __name__ == "__main__":
    unittest.main()
