# Devcontainer

This devcontainer runs peeps-scheduler inside an isolated `agent-sandbox`
container.

## Commands

`agent-sandbox restart peeps-scheduler`, with no flag, does not read
`devcontainer.json` again. It only resumes the existing container.
Different changes need different commands:

- A change to `mounts`, `postStartCommand`, or `customizations.agent-sandbox`:
  `agent-sandbox restart peeps-scheduler --recreate`
- A change to `Dockerfile`: `agent-sandbox rebuild peeps-scheduler`
- No sandbox-related change: no command needed

## What's here

- `Dockerfile`: installs Python dependencies with `uv sync` from
  `pyproject.toml` and `uv.lock`, Node dependencies from `package.json`, plus
  a pre-baked VS Code Server (see below).
- `claude-code/managed-settings.json`: Claude Code settings for this sandbox.
  It turns auto-memory off: the vault holds this project's memory.

## The Python environment lives at `/opt/venv`

`uv sync --frozen` builds `/opt/venv` at image build time, from
`pyproject.toml` and `uv.lock`, and the `Dockerfile` puts `/opt/venv/bin`
first on `PATH`. So `python`, `pytest` and `ruff` all resolve there, with no
activation.

The venv is in the image, not in the workspace. A `.venv` inside the project
directory would be hidden by the bind mount at start, so it cannot work
there. A `.venv` left over on the host is also ignored in the container,
because nothing activates it and `/opt/venv/bin` comes first.

`uv.lock` is committed. To change a dependency: edit `pyproject.toml`, run
`uv lock`, commit both files, then `agent-sandbox rebuild peeps-scheduler`.

## The editable install runs on start, not at build time

`postStartCommand` runs `uv pip install --no-deps -e .` into `/opt/venv`
each time the sandbox starts or resumes. This cannot happen in the
`Dockerfile` instead: the real `src/` tree is not part of the image. Only
`pyproject.toml`, `uv.lock` and `package.json` are copied in, to install
dependencies. The project's actual source code arrives later, as a bind
mount, when the container starts. The editable install has to wait until
then too.

`--no-deps` is safe because `uv sync` already installed every dependency
from the lock file.

This is also why the CLI works without `PYTHONPATH=src` set: the editable
install puts `peeps_scheduler` on the interpreter's import path directly.

## VS Code Server

The server is not in the image. VS Code installs a build that matches the
host client into the `peeps-scheduler-vscode-server` volume on the first
attach, so the first attach after a client update is slow once.

After a VS Code update, restart the sandbox before you attach
(`agent-sandbox restart peeps-scheduler`). The old server keeps running
in the container, and the Dev Containers extension fails to stop it under
rootless Podman, so the attach hangs and ends with "Cannot resolve
authority".

## Attaching from VS Code

VS Code needs the "Dev Containers" extension. It also needs these user
settings, since this sandbox runs on rootless Podman under WSL2, not Docker
Desktop:

- `dev.containers.dockerPath`: `"podman"`
- `dev.containers.executeInWSL`: `true`
- `dev.containers.executeInWSLDistro`: your WSL distro name
- `dev.containers.dockerSocketPath`: `"/run/user/<uid>/podman/podman.sock"`

Then: Command Palette -> "Dev Containers: Attach to Running Container" ->
`agent-sandbox-peeps-scheduler`.

## Tab completion

`peeps-scheduler` is installed as a console script (see `[project.scripts]`
in `pyproject.toml`), with `argcomplete` wired into `main.py`. The
`Dockerfile` registers the shell hook (`register-python-argcomplete`) in
`.bashrc`.

## Bash history

Persistent, per-project bash history is handled by `agent-sandbox` itself,
not by anything in this directory. See that project's own docs.
