"""CLI smoke tests and independent validator helper."""

import json

from nfs_copy_validator.__main__ import main
from nfs_copy_validator.scenarios import build_world
from nfs_copy_validator.validator import validate_unaffected_path_access


def test_cli_chaos_command_reports_success(capsys):
    assert main([]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["result"]["commit_count"] == 1


def test_cli_benchmark_command_reports_slo(capsys):
    assert main(["--benchmark", "--jobs", "12"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["checks"]["overall"] is True
    assert payload["throughput_ratio"] >= 0.75
    assert payload["resilient"]["success_rate"] >= 0.99


def test_unaffected_path_validator_helper():
    world = build_world()
    assert validate_unaffected_path_access(
        world.fs,
        "/mnt/dst/unrelated.txt",
        b"unaffected-filesystem-content\n" * 8,
    )
