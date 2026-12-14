#!/bin/bash
# IOPS Exit Handler - Centralized exit coordination for all IOPS features
# This file is auto-generated and sourced by the main script.
# It provides a single EXIT trap that executes all registered cleanup actions.

# Registry of exit actions (function names to call on exit)
_IOPS_EXIT_ACTIONS=()

# Register a cleanup action to run on script exit
# Usage: _iops_register_exit "function_name"
# Performance: O(1) - just appends to array
_iops_register_exit() {
    _IOPS_EXIT_ACTIONS+=("$1")
}

# Execute all registered exit actions
# Called by the EXIT trap - runs each action in registration order
# Each action runs in isolation (failures don't affect other actions)
_iops_run_exit_actions() {
    for _iops_action in "${_IOPS_EXIT_ACTIONS[@]}"; do
        $_iops_action 2>/dev/null || true
    done
}

# Set the single EXIT trap for the entire script
trap '_iops_run_exit_actions' EXIT
