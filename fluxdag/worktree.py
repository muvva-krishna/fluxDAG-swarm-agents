"""Real git worktree isolation for parallel FluxDAG swarm workers."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
import subprocess
from typing import Any

_GIT_IDENTITY_ARGS = ["-c", "user.name=FluxDAG", "-c", "user.email=fluxdag@local"]
_SAFE_SLUG_RE = re.compile(r"[^a-zA-Z0-9._-]+")


class WorktreeError(RuntimeError):
    """Raised when a git worktree operation fails."""


@dataclass
class WorktreeInfo:
    """Metadata for a worker's isolated git worktree."""

    repo_root: str
    worktree_path: str
    branch: str
    run_id: str
    node_id: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "repo_root": self.repo_root,
            "worktree_path": self.worktree_path,
            "branch": self.branch,
            "run_id": self.run_id,
            "node_id": self.node_id,
        }


def _slug(value: str) -> str:
    cleaned = _SAFE_SLUG_RE.sub("-", value.strip()).strip("-")
    return cleaned or "item"


def _run_git(
    args: list[str],
    cwd: Path,
    check: bool = True,
    with_identity: bool = False,
) -> subprocess.CompletedProcess[str]:
    cmd = ["git"] + (_GIT_IDENTITY_ARGS if with_identity else []) + args
    proc = subprocess.run(
        cmd,
        cwd=str(cwd),
        capture_output=True,
        text=True,
        check=False,
    )
    if check and proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise WorktreeError(f"git {' '.join(args)} failed ({proc.returncode}): {detail}")
    return proc


class WorktreeManager:
    """Creates, diffs, commits, safely merges (fail-closed), and cleans up git worktrees."""

    def is_git_repo(self, root: Path) -> bool:
        if not root.exists():
            return False
        proc = _run_git(["rev-parse", "--is-inside-work-tree"], cwd=root, check=False)
        return proc.returncode == 0 and proc.stdout.strip().lower() == "true"

    def _worktree_path(self, repo_root: Path, run_id: str, node_id: str) -> Path:
        return repo_root / ".fluxdag" / "worktrees" / _slug(run_id) / _slug(node_id)

    def _branch_name(self, run_id: str, node_id: str) -> str:
        return f"fluxdag/{_slug(run_id)}/{_slug(node_id)}"

    def create_worktree(
        self,
        repo_root: str | Path,
        run_id: str,
        node_id: str,
        base_ref: str = "HEAD",
    ) -> WorktreeInfo:
        root = Path(repo_root).resolve()
        if not self.is_git_repo(root):
            raise WorktreeError(f"'{root}' is not a git repository")

        wt_path = self._worktree_path(root, run_id, node_id)
        branch = self._branch_name(run_id, node_id)

        if wt_path.exists() and (wt_path / ".git").exists():
            return WorktreeInfo(
                repo_root=str(root),
                worktree_path=str(wt_path),
                branch=branch,
                run_id=run_id,
                node_id=node_id,
            )

        wt_path.parent.mkdir(parents=True, exist_ok=True)
        # Keep .fluxdag/ out of user `git status` via repo-local info/exclude.
        exclude_path = root / ".git" / "info" / "exclude"
        if exclude_path.parent.exists():
            existing_ex = exclude_path.read_text(encoding="utf-8") if exclude_path.exists() else ""
            if ".fluxdag/" not in existing_ex:
                sep = "" if (not existing_ex or existing_ex.endswith("\n")) else "\n"
                exclude_path.write_text(existing_ex + sep + ".fluxdag/\n", encoding="utf-8")
        # Check if branch already exists
        branch_check = _run_git(
            ["rev-parse", "--verify", f"refs/heads/{branch}"],
            cwd=root,
            check=False,
        )
        if branch_check.returncode == 0:
            _run_git(["worktree", "add", str(wt_path), branch], cwd=root)
        else:
            _run_git(["worktree", "add", "-b", branch, str(wt_path), base_ref], cwd=root)

        return WorktreeInfo(
            repo_root=str(root),
            worktree_path=str(wt_path),
            branch=branch,
            run_id=run_id,
            node_id=node_id,
        )

    def diff_worktree(self, info: WorktreeInfo) -> dict[str, Any]:
        wt_path = Path(info.worktree_path)
        if not wt_path.exists():
            return {"exists": False, "dirty": False, "status": "", "diff_stat": "", "files": []}

        status_proc = _run_git(["status", "--porcelain"], cwd=wt_path, check=False)
        stat_proc = _run_git(["diff", "--stat", "HEAD"], cwd=wt_path, check=False)
        committed_proc = _run_git(
            ["diff", "--name-only", f"{info.branch}...HEAD"],
            cwd=Path(info.repo_root),
            check=False,
        )
        lines = [ln for ln in status_proc.stdout.splitlines() if ln.strip()]
        files: list[str] = []
        for ln in lines:
            entry = ln[3:].strip()
            if entry and entry not in files:
                files.append(entry)
        # Also include files changed in commits on branch vs current repo HEAD
        branch_diff = _run_git(
            ["diff", "--name-only", f"HEAD...{info.branch}"],
            cwd=Path(info.repo_root),
            check=False,
        )
        if branch_diff.returncode == 0:
            for fname in branch_diff.stdout.splitlines():
                f = fname.strip()
                if f and f not in files:
                    files.append(f)

        return {
            "exists": True,
            "dirty": bool(lines),
            "status": status_proc.stdout.strip(),
            "diff_stat": stat_proc.stdout.strip(),
            "files": files,
            "branch": info.branch,
            "ahead_ref": committed_proc.returncode == 0,
        }

    def commit_worktree_changes(self, info: WorktreeInfo, message: str) -> str | None:
        wt_path = Path(info.worktree_path)
        if not wt_path.exists():
            return None
        status_proc = _run_git(["status", "--porcelain"], cwd=wt_path)
        if not status_proc.stdout.strip():
            return None
        _run_git(["add", "-A"], cwd=wt_path)
        _run_git(["commit", "-m", message], cwd=wt_path, with_identity=True)
        sha_proc = _run_git(["rev-parse", "HEAD"], cwd=wt_path)
        return sha_proc.stdout.strip()

    def land_worktree(
        self,
        repo_root: str | Path,
        info: WorktreeInfo,
        commit_message: str | None = None,
    ) -> dict[str, Any]:
        """Commit worker changes and merge branch into coordinator repo; fail-closed on conflict."""
        root = Path(repo_root).resolve()
        sha = self.commit_worktree_changes(
            info,
            commit_message or f"fluxdag({info.node_id}): land worktree changes",
        )
        changed_proc = _run_git(
            ["diff", "--name-only", f"HEAD...{info.branch}"],
            cwd=root,
            check=False,
        )
        files_changed = [ln.strip() for ln in changed_proc.stdout.splitlines() if ln.strip()]

        merge_proc = _run_git(
            ["merge", "--no-ff", "--no-edit", info.branch],
            cwd=root,
            check=False,
            with_identity=True,
        )
        if merge_proc.returncode != 0:
            conflict_proc = _run_git(
                ["diff", "--name-only", "--diff-filter=U"],
                cwd=root,
                check=False,
            )
            conflict_files = [ln.strip() for ln in conflict_proc.stdout.splitlines() if ln.strip()]
            # Fail closed: never leave coordinator repo in a half-merged state.
            _run_git(["merge", "--abort"], cwd=root, check=False)
            return {
                "landed": False,
                "conflict": True,
                "branch": info.branch,
                "commit": sha,
                "files": conflict_files or files_changed,
                "error": (merge_proc.stderr or merge_proc.stdout).strip(),
            }

        head_sha = _run_git(["rev-parse", "HEAD"], cwd=root).stdout.strip()
        return {
            "landed": True,
            "conflict": False,
            "branch": info.branch,
            "commit": sha,
            "merge_commit": head_sha,
            "files": files_changed,
        }

    def remove_worktree(
        self,
        repo_root: str | Path,
        info: WorktreeInfo,
        delete_branch: bool = True,
    ) -> bool:
        root = Path(repo_root).resolve()
        wt_path = Path(info.worktree_path)
        removed = False
        if wt_path.exists():
            proc = _run_git(["worktree", "remove", "--force", str(wt_path)], cwd=root, check=False)
            removed = proc.returncode == 0
        if delete_branch:
            _run_git(["branch", "-D", info.branch], cwd=root, check=False)
        _run_git(["worktree", "prune"], cwd=root, check=False)
        return removed
