FROM localhost/pkm-vault:latest

RUN apt-get update && apt-get install -y --no-install-recommends \
        python3-venv \
        python-is-python3 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Dependencies go into a venv in the image, not in the workspace: the repo is
# a bind mount, and a .venv inside it would be hidden at start. Only the
# manifest and the lock file are copied; the project itself is installed at
# start (postStartCommand), when the real src/ tree arrives.
COPY pyproject.toml uv.lock /tmp/proj/
ENV UV_PROJECT_ENVIRONMENT=/opt/venv
RUN cd /tmp/proj && uv sync --frozen --extra dev --no-install-project && rm -rf /tmp/proj
ENV PATH="/opt/venv/bin:$PATH"

COPY package.json /tmp/package.json
RUN npm install -g $(jq -r '.devDependencies | to_entries | map("\(.key)@\(.value)") | join(" ")' /tmp/package.json) \
    && rm /tmp/package.json

# Tab completion for the `peeps-scheduler` entry point (via argcomplete).
# The entry point itself comes from postStartCommand's `uv pip install -e .`,
# not this image - this just registers the shell hook for when it's there.
RUN echo 'eval "$(register-python-argcomplete peeps-scheduler)"' >> /root/.bashrc
