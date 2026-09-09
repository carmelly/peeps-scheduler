FROM localhost/agent-sandbox-base:latest

RUN apt-get update && apt-get install -y --no-install-recommends \
        python3-pip \
        python3-venv \
        python-is-python3 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml /tmp/pyproject.toml
RUN python3 -c "\
import tomllib, subprocess; \
p = tomllib.load(open('/tmp/pyproject.toml', 'rb'))['project']; \
deps = p['dependencies'] + p['optional-dependencies']['dev']; \
subprocess.check_call(['pip', 'install', '--break-system-packages', '--no-cache-dir', *deps])" \
    && rm /tmp/pyproject.toml

COPY package.json /tmp/package.json
RUN npm install -g $(jq -r '.devDependencies | to_entries | map("\(.key)@\(.value)") | join(" ")' /tmp/package.json) \
    && rm /tmp/package.json

# Tab completion for the `peeps-scheduler` entry point (via argcomplete).
# The entry point itself comes from postStartCommand's `pip install -e .`,
# not this image - this just registers the shell hook for when it's there.
RUN echo 'eval "$(register-python-argcomplete peeps-scheduler)"' >> /root/.bashrc

# Pre-bakes VS Code Server + extensions for fast "Attach to Running
# Container". Must match the host's commit (`code --version`); a mismatch
# just falls back to a fresh download, not a break. To refresh: bump
# VSCODE_COMMIT, then `agent-sandbox rebuild peeps-scheduler`.
ARG VSCODE_COMMIT=88e44fa0e00b08f7758b4f6d05632e4fd5e4df6f
RUN mkdir -p "/root/.vscode-server/bin/${VSCODE_COMMIT}" \
    && curl -fsSL "https://update.code.visualstudio.com/commit:${VSCODE_COMMIT}/server-linux-x64/stable" \
        -o /tmp/vscode-server.tar.gz \
    && tar -xzf /tmp/vscode-server.tar.gz -C "/root/.vscode-server/bin/${VSCODE_COMMIT}" --strip-components=1 \
    && rm /tmp/vscode-server.tar.gz \
    && "/root/.vscode-server/bin/${VSCODE_COMMIT}/bin/code-server" \
        --install-extension ms-python.python \
        --install-extension ms-python.vscode-pylance \
        --install-extension charliermarsh.ruff \
        --install-extension esbenp.prettier-vscode \
        --install-extension davidanson.vscode-markdownlint \
        --install-extension GamemodeOne.json-compact-prettier
