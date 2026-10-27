#!/bin/bash
# Setup script for peeps-scheduler
# Configures git hooks, hydrates the peeps-config overlay, installs Node deps
# Usage: ./scripts/setup.sh [--dev]
#
# Python dependencies are not installed here. The sandbox image holds them in
# /opt/venv. See .devcontainer/README.md.
#
# Modes:
#   ./scripts/setup.sh          Production: nothing to do
#   ./scripts/setup.sh --dev    Development: git hooks + hydration + Node deps

set -e

# Source shared library
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$SCRIPT_DIR/.peeps-lib.sh"

# Parse arguments
MODE="prod"
if [ "$1" = "--dev" ]; then
    MODE="dev"
elif [ -n "$1" ]; then
    echo "Usage: $0 [--dev]"
    echo ""
    echo "Modes:"
    echo "  $0              Production: nothing to do"
    echo "  $0 --dev        Development: git hooks + hydration + Node deps"
    exit 1
fi

print_status "info" "Setting up project ($MODE mode)..."
echo ""

# Development-only: Initialize git hooks and hydrate
if [ "$MODE" = "dev" ]; then
    print_status "info" "Initializing git hooks..."
    git config core.hooksPath .githooks
    print_status "success" "Git hooks configured"

    echo ""

    if [ -d "peeps-config" ]; then
        print_status "info" "Configuring submodules..."
        ./peeps-config/scripts/hydrate.sh
    else
        print_status "info" "peeps-config not found, skipping submodule setup"
    fi

    echo ""
fi

# No Python setup here. The sandbox image builds /opt/venv from pyproject.toml
# and uv.lock, and devcontainer.json's postStartCommand does the editable
# install into it at every container start.

# Development-only: Install Node dependencies
if [ "$MODE" = "dev" ]; then
    echo ""
    print_status "info" "Installing Node dependencies..."
    if [ -f "package.json" ]; then
        npm install
        print_status "success" "Node dependencies installed"
    else
        print_status "info" "No package.json found, skipping Node dependencies"
    fi
fi

echo ""
print_status "success" "Setup complete ($MODE mode)!"