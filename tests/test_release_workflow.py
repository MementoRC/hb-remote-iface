"""Guard the release workflow's promotion-only tagging (Codex #68 finding 1).

Release-please runs on development for PR upkeep only. The tag targets the development-side
second parent of the promotion merge (github.sha^2, parents[1]), after a parent-count check
and a tree-equality check against the promoted SHA; otherwise the step fails closed. The
version (manifest) and CHANGELOG are still read at github.sha ($SHA), which is equivalent
because the trees are equal.
"""

from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

_WORKFLOW = Path(__file__).resolve().parent.parent / ".github" / "workflows" / "release-please.yml"


def _steps() -> dict[str, dict]:
    workflow = yaml.safe_load(_WORKFLOW.read_text(encoding="utf-8"))
    return {step["name"]: step for step in workflow["jobs"]["release-please"]["steps"]}


def _release_post_command(script: str) -> str:
    """The `gh api -X POST .../releases` command with its backslash-continued lines."""
    lines = script.splitlines()
    marker = 'gh api -X POST "repos/$GH_REPO/releases"'
    start = next(i for i, line in enumerate(lines) if marker in line)
    end = start
    while lines[end].rstrip().endswith("\\"):
        end += 1
    return "\n".join(lines[start : end + 1])


def test_release_please_action_runs_on_development_only_and_never_tags() -> None:
    step = _steps()["Release Please"]
    assert step["if"] == "github.ref == 'refs/heads/development'"
    assert step["with"]["target-branch"] == "development"
    assert step["with"]["skip-github-release"] is True


def test_tag_step_runs_on_main_only_and_targets_the_development_parent() -> None:
    step = _steps()["Tag the promoted release"]
    # push events only, main only, never on a branch deletion: exact expression, so a flipped
    # operator (&& to ||) or a reordered/extra clause fails
    assert step["if"] == (
        "github.event_name == 'push' && github.ref == 'refs/heads/main' && !github.event.deleted"
    )
    assert step["env"]["SHA"] == "${{ github.sha }}"
    script = step["run"]
    # version and notes still come from the promoted commit
    assert 'version=$(manifest_version "$SHA")' in script
    assert ".release-please-manifest.json?ref=$1" in script
    assert "CHANGELOG.md?ref=$SHA" in script
    # the tag goes on the development parent (second parent of the promotion merge)
    assert """TARGET=$(jq -r '.parents[1].sha' <<<"$commit_json")""" in script
    assert '-f target_commitish="$TARGET"' in _release_post_command(script)
    assert '--target "$SHA"' not in script


def test_tag_step_fails_closed_unless_the_development_parent_matches_the_promotion() -> None:
    script = _steps()["Tag the promoted release"]["run"]
    # a non-merge (squash/rebase) promotion has != 2 parents: refuse
    assert 'commit_json=$(gh api "repos/$GH_REPO/commits/$SHA")' in script
    assert '[ "$parent_count" != "2" ]' in script
    # tree-equality check of the promoted SHA against the development parent: refuse on drift
    assert 'promoted_tree=$(gh api "repos/$GH_REPO/git/commits/$SHA" --jq .tree.sha)' in script
    assert 'target_tree=$(gh api "repos/$GH_REPO/git/commits/$TARGET" --jq .tree.sha)' in script
    assert '[ "$promoted_tree" != "$target_tree" ]' in script
    # both refusals exit non-zero, before the target is ever used to publish
    for condition in ('[ "$parent_count" != "2" ]', '[ "$promoted_tree" != "$target_tree" ]'):
        branch = script.split(condition, 1)[1].split("\nfi\n", 1)[0]
        assert "exit 1" in branch
    tree_check = script.index('[ "$promoted_tree" != "$target_tree" ]')
    assert tree_check < script.index('gh api -X POST "repos/$GH_REPO/releases"')
