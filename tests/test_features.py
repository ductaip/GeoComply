import math

import pytest

from geo_risk.features import FEATURE_NAMES, featurize, parse_ua, payload_features, parse_payload

CLEAN = {
    "session_id": "s_x", "account_id": "acct_x", "event_ts": "2026-10-04T05:24:22.173758Z",
    "sensor_payload": '{"gyro":{"mean":-0.7,"var":0.6,"n":26},"accel":{"mean":1.2,"var":0.2,"n":10}}',
    "granted_permissions": "contacts;phone.state;wifi.state",
    "client_ua": "gcapp-4.0.8-STABLE os_a",
    "handshake_ms": "33.18", "retry_count": "0", "sensor_consistency": "0.839",
    "session_duration_s": "252.26", "scan_duration_ms": "1355.0", "visible_network_count": "5",
    "battery_level": "", "storage_free_ratio": "0.373", "ram_used_ratio": "0.627",
    "process_count": "93", "step_ratio": "0.00013", "hour_of_day": "5",
    "connection_type": "wifi", "os_family": "os_a", "app_build_channel": "stable",
    "noise_a": "-1.9", "noise_b": "50.8", "noise_c": "-0.5",
}


@pytest.mark.parametrize("ua,expected", [
    ("GCApp/6.7.0 (os_b; build=stable)", ("slash", "os_b", "stable")),
    ("OS_A GCApp v4.4.8 [stable]", ("bracket", "os_a", "stable")),
    ("gcapp-3.8.3-BETA os_b", ("dash", "os_b", "beta")),
])
def test_ua_three_formats_normalise_to_same_fields(ua, expected):
    parsed = parse_ua(ua)
    assert (parsed["format"], parsed["os"], parsed["channel"]) == expected


def test_unknown_ua_is_flagged_not_crashing():
    feats, issues = featurize({**CLEAN, "client_ua": "curl/8.0"})
    assert feats["ua_parse_failed"] == 1.0
    assert "unparsed_client_ua" in issues


def test_ua_mismatch_flag():
    feats, _ = featurize({**CLEAN, "client_ua": "gcapp-4.0.8-STABLE os_b"})
    assert feats["ua_os_mismatch"] == 1.0 and feats["ua_channel_mismatch"] == 0.0


def test_payload_summary():
    f = payload_features(parse_payload(CLEAN["sensor_payload"]))
    assert f["pl_n_sensors"] == 2 and f["pl_n_total"] == 36
    assert f["pl_var_min"] == pytest.approx(0.2) and f["pl_var_mean"] == pytest.approx(0.4)
    assert f["pl_has_gyro"] == 1 and f["pl_has_baro"] == 0


def test_permissions():
    feats, _ = featurize(CLEAN)
    assert feats["perm_count"] == 3 and feats["perm_contacts"] == 1 and feats["perm_sms"] == 0


def test_hour_comes_from_event_ts_not_hour_of_day():
    a, _ = featurize(CLEAN)
    b, _ = featurize({**CLEAN, "hour_of_day": "17"})
    assert a == b  # hour_of_day is ignored
    assert a["ts_hour_sin"] == pytest.approx(math.sin(2 * math.pi * (5 + 24 / 60) / 24))


@pytest.mark.parametrize("col", ["noise_a", "noise_b", "noise_c", "account_id", "hour_of_day"])
def test_excluded_columns_do_not_affect_features(col):
    a, _ = featurize(CLEAN)
    b, _ = featurize({**CLEAN, col: "999"})
    assert a == b


def test_no_excluded_column_in_feature_names():
    banned = {"num_noise_a", "num_noise_b", "num_noise_c", "num_hour_of_day",
              "account_id", "ua_version", "ver_major"}
    assert banned.isdisjoint(FEATURE_NAMES)
    assert not [n for n in FEATURE_NAMES if "noise" in n or "version" in n]


def test_clean_record_has_no_issues_and_fixed_columns():
    feats, issues = featurize(CLEAN)
    assert issues == []
    assert list(feats) == FEATURE_NAMES


def test_legit_empty_value_is_not_an_issue():
    feats, issues = featurize(CLEAN)  # battery_level is ''
    assert math.isnan(feats["num_battery_level"]) and issues == []
