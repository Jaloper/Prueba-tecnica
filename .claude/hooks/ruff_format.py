"""PostToolUse hook: format and lint an edited Python file with ruff inside the Docker image.

Ruff is not installed on the host, so it runs in the project's `app` container. Exit codes follow
the Claude Code hook contract: 0 = ok, 1 = non-blocking warning for the user, 2 = lint errors
that are fed back to Claude so it can fix them.
"""

import json
import os
import subprocess
import sys
from pathlib import Path


def main() -> int:
    payload = json.loads(sys.stdin.buffer.read().decode("utf-8"))
    file_path = payload.get("tool_input", {}).get("file_path", "")
    if not file_path.endswith(".py"):
        return 0

    project_dir = Path(os.environ.get("CLAUDE_PROJECT_DIR") or payload.get("cwd", ".")).resolve()
    try:
        target = Path(file_path).resolve().relative_to(project_dir).as_posix()
    except ValueError:
        return 0  # File outside the project: nothing to do.

    docker_check = subprocess.run(["docker", "info"], capture_output=True)
    if docker_check.returncode != 0:
        print("ruff hook skipped: Docker is not running.", file=sys.stderr)
        return 1

    command = f"ruff format '{target}' && ruff check --fix '{target}'"
    result = subprocess.run(
        ["docker", "compose", "run", "--rm", "-T", "app", "sh", "-c", command],
        cwd=project_dir,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if result.returncode != 0:
        print(f"ruff found issues in {target}:\n{result.stdout}{result.stderr}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
