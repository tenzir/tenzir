"""Unit tests for observable schema annotations, without network access.

Run with:
    uv run --no-project --with pytest --with requests pytest scripts/tests/test_ocsf_observables.py
"""

import copy
import importlib.util
import io
import re
from pathlib import Path

import pytest


SCRIPT = Path(__file__).resolve().parents[1] / "ocsf-schemas.py"
spec = importlib.util.spec_from_file_location("ocsf_schemas", SCRIPT)
schemas = importlib.util.module_from_spec(spec)
spec.loader.exec_module(schemas)


def schema_fixture():
    source = {
        "version": "1.9.0",
        "types": {
            "ip_t": {"type": "string_t", "observable": 2},
            "string_t": {"type": "string_t"},
            "integer_t": {"type": "integer_t"},
        },
        "dictionary": {
            "attributes": {
                "address": {"type": "ip_t", "observable": 5},
                "label": {"type": "string_t", "observable": 1},
            }
        },
        "objects": {
            "process": {
                "observable": 25,
                "attributes": {
                    "address": {"type": "ip_t", "observable": 6},
                    "label": {"type": "string_t", "observable": 8},
                    "specific": {"type": "string_t", "observable": 39},
                    "parent_process": {"type": "object_t", "object_type": "process"},
                    "restricted": {
                        "type": "ip_t",
                        "profile": "host",
                        "extension": "linux",
                    },
                },
            },
            "observable": {
                "attributes": {
                    "type_id": {
                        "type": "integer_t",
                        "sibling": "type",
                        "enum": {
                            "1": {"caption": "Hostname"},
                            "2": {"caption": "IP Address"},
                            "5": {"caption": "Email Address"},
                            "25": {"caption": "Process"},
                        },
                    }
                }
            },
        },
        "classes": {
            "event": {
                "uid": 4001,
                "attributes": {
                    "process": {"type": "object_t", "object_type": "process"},
                    "custom": {"type": "string_t", "observable": 13},
                    "path_only": {"type": "string_t"},
                },
            }
        },
    }
    for kind in ("objects", "classes"):
        for name, entity in source[kind].items():
            entity.update(name=name, caption=name, description=name)
            for definition in entity["attributes"].values():
                definition.setdefault("requirement", "optional")
    return source


def render(source):
    source = copy.deepcopy(source)
    schemas.annotate_observables(source)
    schemas.patch_types(source)
    output = io.StringIO()
    writer = schemas.Writer(output)
    schemas.emit_objects(writer, source)
    schemas.emit_classes(writer, source)
    return output.getvalue()


def test_precedence_and_all_declaration_sources():
    source = schema_fixture()
    schemas.annotate_observables(source)
    process = source["objects"]["process"]
    assert process["observable"] == 25
    assert process["attributes"]["address"]["observable"] == 2
    assert process["attributes"]["label"]["observable"] == 1
    assert process["attributes"]["specific"]["observable"] == 39
    assert source["classes"]["event"]["attributes"]["custom"]["observable"] == 13
    assert "observable" not in source["classes"]["event"]["attributes"]["path_only"]


def test_declaration_fallback_preserves_the_winning_rule():
    for depth, expected in enumerate((2, 5, 6, 0)):
        source = schema_fixture()
        if depth >= 1:
            source["types"]["ip_t"].pop("observable")
        if depth >= 2:
            source["dictionary"]["attributes"]["address"].pop("observable")
        if depth >= 3:
            source["objects"]["process"]["attributes"]["address"].pop("observable")
        schemas.annotate_observables(source)
        assert (
            source["objects"]["process"]["attributes"]["address"].get("observable", 0)
            == expected
        )


def test_modern_normalization_and_casting_profile_metadata_stay_intact():
    source = schema_fixture()
    source["dictionary"]["types"] = {"attributes": source.pop("types")}
    source["extensions"] = {"linux": {}}
    field = source["objects"]["process"]["attributes"]["restricted"]
    field.pop("profile")
    field["profiles"] = ["linux/users", "linux/processes"]
    normalized = schemas.normalize_modern_schema(source)
    schemas.annotate_observables(normalized)
    assert field["profile_extensions"] == "linux/users:linux|linux/processes:linux"
    assert field["observable"] == 2
    result = render(normalized)
    assert "#profiles=linux/users|linux/processes" in result
    assert "#profile_extensions=linux/users:linux|linux/processes:linux" in result


def test_array_annotations_are_on_the_list():
    source = schema_fixture()
    source["objects"]["process"]["attributes"]["address"]["is_array"] = True
    assert "address: list<ip> #optional #observable=2," in render(source)


def test_annotations_are_deterministic_and_idempotent():
    source = schema_fixture()
    original = copy.deepcopy(source)
    schemas.annotate_observables(source)
    once = copy.deepcopy(source)
    schemas.annotate_observables(source)
    assert source == once
    assert render(original) == render(source)


def test_legacy_dictionary_and_null_profiles():
    source = schema_fixture()
    source["dictionary_attributes"] = source.pop("dictionary")["attributes"]
    source["objects"]["process"]["attributes"]["label"]["profiles"] = None
    assert "label: string #optional #observable=1," in render(source)


def test_recursive_casting_types_retain_observable_annotations():
    result = render(schema_fixture())
    assert (
        "parent_process: _ocsf.v1_9_0.object.process_nonrecursive #optional,"
    ) in result
    nonrecursive = result.split("type _ocsf.v1_9_0.object.process_nonrecursive =", 1)[1]
    nonrecursive = nonrecursive.split("type _ocsf.v1_9_0.object.process =", 1)[0]
    assert "parent_process:" not in nonrecursive
    assert "#observable=25" in nonrecursive


def test_constraints_and_observables_share_entity_annotations():
    source = schema_fixture()
    source["objects"]["process"]["constraints"] = {"at_least_one": ["address", "label"]}
    source["classes"]["event"]["constraints"] = {"just_one": ["custom", "path_only"]}
    result = render(source)
    assert result.count("} #observable=25 #at_least_one=address|label") == 2
    assert "} #just_one=custom|path_only" in result


def test_extension_qualified_objects_use_the_existing_schema_name():
    source = schema_fixture()
    source["classes"]["event"]["attributes"]["process"]["object_type"] = "linux/process"
    assert "process: _ocsf.v1_9_0.object.process #optional," in render(source)


def test_ordinary_object_types_do_not_repeat_their_target():
    source = schema_fixture()
    for is_array in (False, True):
        source["classes"]["event"]["attributes"]["process"]["is_array"] = is_array
        result = render(source)
        declared = "_ocsf.v1_9_0.object.process"
        if is_array:
            declared = f"list<{declared}>"
        assert f"process: {declared} #optional," in result
        assert "#ocsf_object" not in result


def test_recursive_object_lists_use_the_nonrecursive_type():
    source = schema_fixture()
    source["objects"]["process"]["attributes"]["parent_process"]["is_array"] = True
    assert (
        "parent_process: list<_ocsf.v1_9_0.object.process_nonrecursive> #optional,"
    ) in render(source)


def test_generic_json_objects_remain_opaque():
    source = schema_fixture()
    source["classes"]["event"]["attributes"]["unmapped"] = {
        "type": "object_t",
        "object_type": "object",
        "requirement": "optional",
    }
    result = render(source)
    assert (
        "unmapped: null #variant #must_be_record #optional #nullify_empty_records,"
        in result
    )


def test_captions_reuse_the_existing_enum_annotation():
    source = schema_fixture()
    enum = source["objects"]["observable"]["attributes"]["type_id"]["enum"]
    assert (
        f"type_id: int64 #optional #enum={schemas.hash_enum(enum)} #sibling=type,"
        in render(source)
    )


def test_object_and_field_declarations_are_kept_separate():
    source = schema_fixture()
    source["classes"]["event"]["attributes"]["process"]["observable"] = 24
    result = render(source)
    assert "} #observable=25" in result
    assert "process: _ocsf.v1_9_0.object.process #optional #observable=24," in result


def test_no_second_metadata_format_is_generated():
    result = render(schema_fixture())
    assert not re.search(r"observable_(path|schemas|fields|types|objects)", result)


def render_observable_types(source, tmp_path):
    target = tmp_path / "types.inc"
    schemas.write_observable_types(
        {source["version"]: schemas.collect_observable_types(source)}, target
    )
    return re.findall(r'X\("([^\"]+)", (\d+)\)', target.read_text())


def test_only_exact_enum_captions_are_generated(tmp_path):
    source = schema_fixture()
    source["objects"]["observable"]["attributes"]["type_id"]["enum"]["77"] = {
        "caption": "Future Object: uid"
    }
    assert render_observable_types(source, tmp_path) == [
        ("Hostname", "1"),
        ("IP Address", "2"),
        ("Email Address", "5"),
        ("Process", "25"),
        ("Future Object: uid", "77"),
    ]


def test_unknown_and_other_are_not_selectable_types(tmp_path):
    source = schema_fixture()
    enum = source["objects"]["observable"]["attributes"]["type_id"]["enum"]
    enum.update({"0": {"caption": "Unknown"}, "99": {"caption": "Other"}})
    assert {uid for _, uid in render_observable_types(source, tmp_path)} == {
        "1",
        "2",
        "5",
        "25",
    }


def test_qualified_captions_keep_their_spelling(tmp_path):
    source = schema_fixture()
    source["objects"]["observable"]["attributes"]["type_id"]["enum"]["48"] = {
        "caption": "Network Endpoint Object: uid"
    }
    assert ("Network Endpoint Object: uid", "48") in render_observable_types(
        source, tmp_path
    )


def test_email_object_uses_its_enum_caption(tmp_path):
    source = schema_fixture()
    source["types"]["email_t"] = {"type": "string_t", "observable": 5}
    source["objects"]["observable"]["attributes"]["type_id"]["enum"]["22"] = {
        "caption": "Email"
    }
    result = render_observable_types(source, tmp_path)
    assert ("Email Address", "5") in result
    assert ("Email", "22") in result
    assert all(name not in ("email", "email_object") for name, _ in result)


def test_captions_that_differ_in_case_are_distinct(tmp_path):
    source = schema_fixture()
    source["objects"]["observable"]["attributes"]["type_id"]["enum"]["77"] = {
        "caption": "hostname"
    }
    result = render_observable_types(source, tmp_path)
    assert ("Hostname", "1") in result
    assert ("hostname", "77") in result


def test_ambiguous_captions_fail_generation(tmp_path):
    source = schema_fixture()
    source["objects"]["observable"]["attributes"]["type_id"]["enum"]["77"] = {
        "caption": "Hostname"
    }
    with pytest.raises(ValueError, match="ambiguous observable caption"):
        render_observable_types(source, tmp_path)


def test_latest_caption_replaces_an_older_spelling(tmp_path):
    target = tmp_path / "types.inc"
    schemas.write_observable_types(
        {"1.0.0": {8: "File Hash"}, "1.1.0": {8: "Hash"}}, target
    )
    assert target.read_text() == schemas.AUTOGEN_HEADER + 'X("Hash", 8)\n'


def test_latest_caption_is_chosen_by_semantic_version(tmp_path):
    target = tmp_path / "types.inc"
    schemas.write_observable_types(
        {
            "1.11.0-dev": {8: "Dev Hash"},
            "1.10.0": {8: "New Hash"},
            "1.9.0": {8: "Old Hash"},
            "1.11.0-alpha": {8: "Alpha Hash"},
        },
        target,
    )
    assert target.read_text() == schemas.AUTOGEN_HEADER + 'X("Dev Hash", 8)\n'
