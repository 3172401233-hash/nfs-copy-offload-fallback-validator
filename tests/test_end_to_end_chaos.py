"""Headline interleaving: source/target timeouts, token reuse and fallback."""

from nfs_copy_validator.scenarios import run_chaos_scenario


def test_full_chaos_scenario_is_safe_and_meets_bounds():
    report = run_chaos_scenario()
    data = report.to_dict()

    assert report.ok
    assert data["validation"]["ok"] is True
    assert report.token_reuse_blocked is True
    assert report.unrelated_access_ok is True

    result = data["result"]
    assert result["status"] == "completed"
    assert result["commit_count"] == 1
    assert result["path_used"] == "client_read_write"
    assert result["source_switches"] == 1
    assert result["fallback_used"] is True
    assert result["attempts"] == 3

    kinds = [event["kind"] for event in data["events"]]
    assert kinds.count("target_committed") == 1
    assert kinds.index("client_fallback_started") < kinds.index("target_committed")
    assert kinds.index("timeout") < kinds.index("client_fallback_started")
    assert "remote_cancel_requested" in kinds
    assert "cancel_acknowledged" in kinds

    checks = data["validation"]["checks"]
    for required in (
        "exactly_one_commit",
        "visible_data_matches_snapshot",
        "visible_attributes_match",
        "visible_acl_matches",
        "at_most_one_source_switch_retry",
        "at_most_one_client_fallback",
        "job_resources_released",
    ):
        assert checks[required] is True, required
