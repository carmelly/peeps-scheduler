#!/bin/bash
# Initialize git hooks for the project
# Run this once after cloning; worktrees share the setting

set -e

echo "Initializing git hooks..."
git config core.hooksPath .githooks

echo "✓ Git hooks configured"
echo ""
echo "Hooks are now active. Pre-commit validation will run on:"
echo "  - Markdown files (check-md.sh --fix)"
echo "  - Python files (ruff check, ruff format --check)"
