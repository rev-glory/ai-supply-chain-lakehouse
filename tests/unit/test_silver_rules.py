"""
Unit tests for the Silver rules. These test the pure-Python logic used by
the check scripts, so they run without starting Spark.

The check modules import pyspark at module level, but nothing is started
until main() runs, so importing them is cheap.
"""

import pytest

from scripts.check_silver_model_licenses import expected_license
from scripts.check_silver_model_lineage_edges import classify_tag
from scripts.spot_check_silver_models import expected_from_payload

CHILD = "owner/child"
KNOWN = {"owner/parent", "owner/child"}


# ---------- lineage tag classification ----------

@pytest.mark.parametrize("relation", ["finetune", "quantized", "adapter", "merge"])
def test_relation_prefixes_are_parsed(relation):
    tag = f"base_model:{relation}:owner/parent"
    edge, reason = classify_tag(CHILD, tag, KNOWN)
    assert reason is None
    assert edge == (CHILD, "owner/parent", relation)


def test_plain_base_model_tag_has_base_relation():
    edge, reason = classify_tag(CHILD, "base_model:owner/parent", KNOWN)
    assert reason is None
    assert edge == (CHILD, "owner/parent", "base")


def test_dataset_tag_is_valid_without_model_lookup():
    # Dataset parents are not checked against silver.models
    edge, reason = classify_tag(CHILD, "dataset:some/dataset", set())
    assert reason is None
    assert edge == (CHILD, "some/dataset", "dataset")


def test_parent_is_lowercased():
    edge, reason = classify_tag(CHILD, "base_model:finetune:Owner/PARENT", KNOWN)
    assert reason is None
    assert edge == (CHILD, "owner/parent", "finetune")


def test_empty_parent_is_malformed():
    _, reason = classify_tag(CHILD, "base_model:finetune:", KNOWN)
    assert reason == "malformed_tag"


def test_empty_plain_base_model_is_malformed():
    _, reason = classify_tag(CHILD, "base_model:", KNOWN)
    assert reason == "malformed_tag"


def test_self_reference_is_rejected():
    _, reason = classify_tag(CHILD, f"base_model:finetune:{CHILD}", KNOWN)
    assert reason == "self_reference"


def test_missing_model_parent_is_parent_not_in_sample():
    _, reason = classify_tag(CHILD, "base_model:finetune:other/missing", KNOWN)
    assert reason == "parent_not_in_sample"


def test_non_lineage_tag_is_ignored():
    edge, reason = classify_tag(CHILD, "license:mit", KNOWN)
    assert edge is None
    assert reason is None


# ---------- license key extraction ----------

def test_license_key_is_lowercased_and_prefix_removed():
    assert expected_license(["license:MIT", "region:us"]) == "mit"


def test_license_key_trims_spaces():
    assert expected_license(["license: apache-2.0 "]) == "apache-2.0"


def test_empty_license_value_is_none():
    assert expected_license(["license:"]) is None


def test_no_license_tag_is_none():
    assert expected_license(["transformers", "region:us"]) is None


def test_no_tags_is_none():
    assert expected_license([]) is None


def test_first_license_tag_wins():
    assert expected_license(["license:mit", "license:apache-2.0"]) == "mit"


# ---------- format and gate flags ----------

def _payload(**overrides):
    base = {
        "id": "owner/model",
        "downloads": 10,
        "likes": 2,
        "private": False,
        "gated": False,
        "siblings": [],
    }
    base.update(overrides)
    return base


def test_safetensors_flag_from_sibling_name():
    p = _payload(siblings=[{"rfilename": "model.safetensors"}])
    flags = expected_from_payload(p)
    assert flags["has_safetensors"] is True
    assert flags["has_pickle_weights"] is False


@pytest.mark.parametrize("name", ["pytorch_model.bin", "weights.PT", "w.pth", "w.pkl", "w.ckpt"])
def test_pickle_flag_is_case_insensitive(name):
    p = _payload(siblings=[{"rfilename": name}])
    flags = expected_from_payload(p)
    assert flags["has_pickle_weights"] is True


def test_no_siblings_means_no_format_flags():
    flags = expected_from_payload(_payload(siblings=[]))
    assert flags["has_safetensors"] is False
    assert flags["has_pickle_weights"] is False


def test_nested_sibling_path_is_matched_by_extension():
    p = _payload(siblings=[{"rfilename": "checkpoint-1/model.safetensors"}])
    assert expected_from_payload(p)["has_safetensors"] is True


def test_manual_gate_sets_is_gated_and_gate_type():
    flags = expected_from_payload(_payload(gated="manual"))
    assert flags["is_gated"] is True
    assert flags["gate_type"] == "manual"


def test_auto_gate_sets_is_gated_and_gate_type():
    flags = expected_from_payload(_payload(gated="auto"))
    assert flags["is_gated"] is True
    assert flags["gate_type"] == "auto"


def test_false_gate_is_not_gated():
    flags = expected_from_payload(_payload(gated=False))
    assert flags["is_gated"] is False
    assert flags["gate_type"] is None


def test_private_flag_is_read():
    assert expected_from_payload(_payload(private=True))["is_private"] is True