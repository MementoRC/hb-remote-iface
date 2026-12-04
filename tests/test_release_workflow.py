"""Guard the release workflow's promotion-only tagging (Codex #68 finding 1).

Release-please runs on development for PR upkeep only; the tag is created on the main
commit that was promoted (github.sha), never on a development merge commit.
"""

from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

_WORKFLOW = Path(__file__).resolve().parent.parent / ".github" / "workflows" / "release-please.yml"


def _steps() -> dict[str, dict]:
    workflow = yaml.safe_load(_WORKFLOW.read_text(encoding="utf-8"))
    return {step["name"]: step for step in workflow["jobs"]["release-please"]["steps"]}


def test_release_please_action_runs_on_development_only_and_never_tags() -> None:
    step = _steps()["Release Please"]
    assert step["if"] == "github.ref == 'refs/heads/development'"
    assert step["with"]["target-branch"] == "development"
    assert step["with"]["skip-github-release"] is True


def test_tag_step_runs_on_main_only_and_targets_the_promoted_sha() -> None:
    step = _steps()["Tag the promoted release"]
    guard = step["if"]
    # push events only, main only, never on a branch deletion
    assert "github.event_name == 'push'" in guard
    assert "github.ref == 'refs/heads/main'" in guard
    assert "!github.event.deleted" in guard
    assert "refs/heads/development" not in guard
    assert step["env"]["SHA"] == "${{ github.sha }}"
    script = step["run"]
    assert '--target "$SHA"' in script
    assert ".release-please-manifest.json?ref=$SHA" in script
    assert "CHANGELOG.md?ref=$SHA" in script
