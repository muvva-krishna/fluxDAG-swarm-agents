"""Tests for real git worktree isolation, parallel commits, clean merge, and conflict fail-closed."""

from __future__ import annotations

from pathlib import Path
import subprocess

from fluxdag.worktree import WorktreeManager


def _init_repo(root: Path) -> None:
    subprocess.run(["git", "init", "-q"], cwd=str(root), check=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=str(root), check=True)
    subprocess.run(["git", "config", "user.email", "test@local"], cwd=str(root), check=True)
    (root / "shared.txt").write_text("line1\nline2\n", encoding="utf-8")
    subprocess.run(["git", "add", "-A"], cwd=str(root), check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=str(root), check=True)


def test_parallel_worktrees_clean_land_and_cleanup(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    wm = WorktreeManager()
    assert wm.is_git_repo(tmp_path)

    wt1 = wm.create_worktree(tmp_path, "run1", "worker-a")
    wt2 = wm.create_worktree(tmp_path, "run1", "worker-b")

    (Path(wt1.worktree_path) / "a.txt").write_text("from A\n", encoding="utf-8")
    (Path(wt2.worktree_path) / "b.txt").write_text("from B\n", encoding="utf-8")

    diff1 = wm.diff_worktree(wt1)
    assert diff1["dirty"] is True
    assert "a.txt" in diff1["files"]

    res1 = wm.land_worktree(tmp_path, wt1)
    res2 = wm.land_worktree(tmp_path, wt2)
    assert res1["landed"] is True and not res1["conflict"]
    assert res2["landed"] is True and not res2["conflict"]

    assert (tmp_path / "a.txt").read_text(encoding="utf-8") == "from A\n"
    assert (tmp_path / "b.txt").read_text(encoding="utf-8") == "from B\n"

    assert wm.remove_worktree(tmp_path, wt1, delete_branch=True) is True
    assert wm.remove_worktree(tmp_path, wt2, delete_branch=True) is True


def test_worktree_merge_conflict_fails_closed(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    wm = WorktreeManager()

    wt1 = wm.create_worktree(tmp_path, "run2", "w1")
    wt2 = wm.create_worktree(tmp_path, "run2", "w2")

    (Path(wt1.worktree_path) / "shared.txt").write_text("edit from w1\nline2\n", encoding="utf-8")
    (Path(wt2.worktree_path) / "shared.txt").write_text("edit from w2\nline2\n", encoding="utf-8")

    res1 = wm.land_worktree(tmp_path, wt1)
    assert res1["landed"] is True

    res2 = wm.land_worktree(tmp_path, wt2)
    assert res2["landed"] is False
    assert res2["conflict"] is True
    assert "shared.txt" in res2["files"]

    # Coordinator repo must remain clean (no half-merged conflict markers)
    status = subprocess.run(
        ["git", "status", "--porcelain"],
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
        check=True,
    )
    assert status.stdout.strip() == ""
    assert (tmp_path / "shared.txt").read_text(encoding="utf-8") == "edit from w1\nline2\n"
