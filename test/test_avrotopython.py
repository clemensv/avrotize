from unittest.mock import patch
import importlib
import unittest
import os
import shutil
import subprocess
import sys
import tempfile
from os import path, getcwd

import pytest

from avrotize.avrotopython import convert_avro_to_python
from avrotize.jsonstoavro import convert_jsons_to_avro

current_script_path = os.path.abspath(__file__)
project_root = os.path.dirname(os.path.dirname(current_script_path))
sys.path.append(project_root)


class TestAvroToPython(unittest.TestCase):
    def test_dependency_imports_are_reproducible_across_hash_seeds(self):
        import json
        from pathlib import Path

        schema = {
            "type": "record", "name": "Observation", "namespace": "example",
            "fields": [
                {"name": name.lower(), "type": {
                    "type": "enum", "name": name, "symbols": ["A", "B"],
                }}
                for name in ("Kind", "State", "Priority")
            ],
        }
        environment = os.environ.copy()
        environment["PYTHONPATH"] = os.pathsep.join(filter(None, [
            project_root, environment.get("PYTHONPATH"),
        ]))
        with tempfile.TemporaryDirectory(prefix="avrotize-import-order-") as directory:
            manifest = Path(directory) / "schema.avsc"
            manifest.write_text(json.dumps(schema), encoding="utf-8")
            baseline = None
            for seed in ("1", "2", "3"):
                environment["PYTHONHASHSEED"] = seed
                output = Path(directory) / f"seed{seed}"
                result = subprocess.run(
                    [
                        sys.executable, "-c",
                        "import sys; "
                        "from avrotize.avrotopython import convert_avro_to_python; "
                        "convert_avro_to_python(sys.argv[1], sys.argv[2], "
                        "package_name='fixture_data', "
                        "dataclasses_json_annotation=True, avro_annotation=True)",
                        str(manifest), str(output),
                    ],
                    cwd=project_root,
                    env=environment,
                    capture_output=True,
                    text=True,
                    timeout=60,
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                sources = {
                    str(file.relative_to(output)): file.read_bytes()
                    for file in (output / "src").rglob("*.py")
                }
                self.assertTrue(sources, "No production Python sources generated")
                for file in output.rglob("*.py"):
                    compile(file.read_bytes(), str(file), "exec")
                if baseline is not None:
                    changed = sorted(
                        file for file in baseline.keys() | sources.keys()
                        if baseline.get(file) != sources.get(file)
                    )
                    self.assertFalse(changed, f"Hash seed {seed}: changed production sources {changed}")
                baseline = sources

    def test_record_union_branches_accept_instances_and_dictionaries(self):
        import io
        import json
        import avro.io
        import avro.schema

        from avrotize.avrotopython import convert_avro_schema_to_python

        schema = {
            "type": "record", "name": "UnionValues", "namespace": "example.union",
            "fields": [
                {"name": "choice", "type": [
                    {"type": "record", "name": "Left",
                     "fields": [{"name": "left", "type": "string"}]},
                    {"type": "record", "name": "Right",
                     "fields": [{"name": "right", "type": "int"}]},
                ]},
                {"name": "optional_choice", "type": ["null", "Left", "Right"],
                 "default": None},
            ],
        }
        with tempfile.TemporaryDirectory(prefix="avrotize-record-union-") as output:
            convert_avro_schema_to_python(
                schema, output, package_name="union_values",
                dataclasses_json_annotation=True, avro_annotation=True,
            )
            generated_src = os.path.join(output, "src")
            sys.path.insert(0, generated_src)
            try:
                module = importlib.import_module("union_values.example.union")
                values = module.UnionValues
                reader_schema = avro.schema.parse(json.dumps(schema))
                for payload in ({"left": ""}, {"right": 0}):
                    branch = module.Left if "left" in payload else module.Right
                    for as_instance in (False, True):
                        with self.subTest(payload=payload, instance=as_instance):
                            record = values(
                                choice=branch(**payload) if as_instance else dict(payload),
                                optional_choice=None,
                            )
                            expected = {"choice": payload, "optional_choice": None}
                            self.assertEqual(
                                json.loads(record.to_byte_array("application/json")), expected)
                            encoded = record.to_byte_array("application/vnd.apache.avro+avro")
                            decoded = avro.io.DatumReader(reader_schema).read(
                                avro.io.BinaryDecoder(io.BytesIO(encoded)))
                            self.assertEqual(decoded, expected)
                            restored = values.from_data(
                                encoded, "application/vnd.apache.avro+avro")
                            self.assertEqual(restored, record)
                            self.assertIsInstance(restored.choice, branch)
                with self.assertRaises(ValueError):
                    values(choice={"unknown": "value"}, optional_choice=None)
            finally:
                sys.path.remove(generated_src)
                for name in list(sys.modules):
                    if name == "union_values" or name.startswith("union_values."):
                        sys.modules.pop(name)

    def test_nested_collection_records_preserve_temporal_and_binary_json_values(self):
        import base64
        import datetime
        import io
        import json
        import avro.io
        import avro.schema

        from avrotize.avrotopython import convert_avro_schema_to_python

        schema = {
            "type": "record", "name": "NestedValues", "namespace": "example.nested",
            "fields": [
                {"name": "items", "type": {"type": "array", "items": {
                    "type": "record", "name": "Observation", "fields": [
                        {"name": "at", "type": {
                            "type": "long", "logicalType": "timestamp-micros"}},
                        {"name": "blob", "type": "bytes"},
                        {"name": "count", "type": ["null", "int"], "default": None},
                        {"name": "labels", "type": {"type": "array", "items": {
                            "type": "enum", "name": "Label", "symbols": ["zero", "one"]}}},
                        {"name": "labels_by_key", "type": {"type": "map", "values": "Label"}},
                    ],
                }}},
                {"name": "by_key", "type": {"type": "map", "values": "Observation"}},
            ],
        }
        with tempfile.TemporaryDirectory(prefix="avrotize-nested-records-") as output:
            convert_avro_schema_to_python(
                schema, output, package_name="nested_values",
                dataclasses_json_annotation=True, avro_annotation=True,
            )
            generated_src = os.path.join(output, "src")
            sys.path.insert(0, generated_src)
            try:
                module = importlib.import_module("nested_values.example.nested")
                instant = datetime.datetime(
                    2024, 1, 1, 0, 0, 0, 123456, tzinfo=datetime.timezone.utc)
                item = {
                    "at": instant, "blob": b"sample", "count": 0,
                    "labels": ["zero"], "labels_by_key": {"sample": "one"},
                }
                payload = {"items": [dict(item)], "by_key": {"sample": dict(item)}}
                record = module.NestedValues.from_serializer_dict(payload)
                json_item = {
                    "at": instant.isoformat(),
                    "blob": base64.b64encode(item["blob"]).decode(),
                    "count": 0,
                    "labels": ["zero"], "labels_by_key": {"sample": "one"},
                }
                self.assertEqual(json.loads(record.to_byte_array("application/json")),
                                 {"items": [json_item], "by_key": {"sample": json_item}})
                encoded = record.to_byte_array("application/vnd.apache.avro+avro")
                reader_schema = avro.schema.parse(json.dumps(schema))
                decoded = avro.io.DatumReader(reader_schema).read(
                    avro.io.BinaryDecoder(io.BytesIO(encoded)))
                self.assertEqual(decoded, payload)
                restored = module.NestedValues.from_data(
                    encoded, "application/vnd.apache.avro+avro")
                self.assertEqual(restored, record)
                self.assertIsInstance(restored.items[0], module.Observation)
                self.assertIsInstance(restored.by_key["sample"], module.Observation)
                empty = module.NestedValues(items=[], by_key={})
                self.assertEqual(json.loads(empty.to_byte_array("application/json")),
                                 {"items": [], "by_key": {}})
            finally:
                sys.path.remove(generated_src)
                for name in list(sys.modules):
                    if name == "nested_values" or name.startswith("nested_values."):
                        sys.modules.pop(name)

    def test_nullable_falsy_values_survive_json_and_avro_roundtrips(self):
        import io
        import json
        import avro.io

        from avrotize.avrotopython import convert_avro_schema_to_python

        schema = {
            "type": "record", "name": "OptionalValues", "namespace": "example.issue591",
            "fields": [
                {"name": "trend", "type": ["null", "int"], "default": None},
                {"name": "km", "type": ["null", "double"], "default": None},
                {"name": "active", "type": ["null", "boolean"], "default": None},
                {"name": "label", "type": ["null", "string"], "default": None},
                {"name": "items", "type": ["null", {"type": "array", "items": "int"}], "default": None},
                {"name": "metadata", "type": ["null", {"type": "map", "values": "string"}], "default": None},
            ],
        }
        with tempfile.TemporaryDirectory(prefix="avrotize-issue591-") as output:
            convert_avro_schema_to_python(
                schema, output, package_name="issue591_values",
                dataclasses_json_annotation=True, avro_annotation=True,
            )
            generated_src = os.path.join(output, "src")
            sys.path.insert(0, generated_src)
            try:
                module = importlib.import_module("issue591_values.example.issue591.optionalvalues")
                values = module.OptionalValues
                cases = [
                    {"trend": 0, "km": 0.0, "active": False, "label": "", "items": [], "metadata": {}},
                    {field["name"]: None for field in schema["fields"]},
                    {"trend": -1, "km": 1.5, "active": True, "label": "test",
                     "items": [0, 1], "metadata": {"key": "value"}},
                ]
                for expected in cases:
                    with self.subTest(values=expected):
                        record = values.from_serializer_dict(expected)
                        self.assertEqual(json.loads(record.to_byte_array("application/json")), expected)
                        encoded = record.to_byte_array("application/vnd.apache.avro+avro")
                        decoded = avro.io.DatumReader(record.AvroType).read(
                            avro.io.BinaryDecoder(io.BytesIO(encoded)))
                        self.assertEqual(decoded, expected)
                        self.assertEqual(values.from_data(encoded, "application/vnd.apache.avro+avro"),
                                         record)
            finally:
                sys.path.remove(generated_src)
                for name in list(sys.modules):
                    if name == "issue591_values" or name.startswith("issue591_values."):
                        sys.modules.pop(name)

    def test_pyproject_declares_avro_runtime_only_with_avro_annotation(self):
        import tomllib

        from avrotize.avrotopython import convert_avro_schema_to_python

        schema = {
            "type": "record",
            "name": "Reading",
            "fields": [{"name": "value", "type": "string"}],
        }
        for avro_annotation in (False, True):
            for json_annotation in (False, True):
                with self.subTest(avro=avro_annotation, json=json_annotation):
                    with tempfile.TemporaryDirectory(prefix="avrotize-issue585-") as output:
                        convert_avro_schema_to_python(
                            schema, output, package_name="sample",
                            avro_annotation=avro_annotation,
                            dataclasses_json_annotation=json_annotation,
                        )
                        with open(os.path.join(output, "pyproject.toml"), "rb") as project:
                            dependencies = tomllib.load(project)["tool"]["poetry"]["dependencies"]
                        if avro_annotation:
                            self.assertEqual(dependencies["avro"], "^1.11.3")
                        else:
                            self.assertNotIn("avro", dependencies)

    def test_convert_address_avsc_to_python(self):
        """ Test converting an address.avsc file to Python """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "address.avsc")
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "address-py")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        convert_avro_to_python(avro_path, py_path)
        new_env = os.environ.copy()
        new_env['PYTHONPATH'] = py_path
        assert subprocess.check_call(
            ['python', '-m', 'pytest'], cwd=py_path, env=new_env, stdout=sys.stdout, stderr=sys.stderr, shell=True) == 0

    def test_convert_address_avsc_to_python_json(self):
        """ Test converting an address.avsc file to Python """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "address.avsc")
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "address-py-json")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        convert_avro_to_python(
            avro_path, py_path, dataclasses_json_annotation=True)
        new_env = os.environ.copy()
        new_env['PYTHONPATH'] = py_path
        assert subprocess.check_call(
            ['python', '-m', 'pytest'], cwd=py_path, env=new_env, stdout=sys.stdout, stderr=sys.stderr, shell=True) == 0
        
    def test_convert_address_avsc_to_python_json_avro(self):
        """ Test converting an address.avsc file to Python """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "address.avsc")
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "address-py-jsonavro")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        convert_avro_to_python(
            avro_path, py_path, dataclasses_json_annotation=True, avro_annotation=True)
        new_env = os.environ.copy()
        new_env['PYTHONPATH'] = py_path
        assert subprocess.check_call(
            ['python', '-m', 'pytest'], cwd=py_path, env=new_env, stdout=sys.stdout, stderr=sys.stderr, shell=True) == 0

    def test_dataclasses_json_logical_date_and_datetime_roundtrip(self):
        """ Test date and timestamp logical types use JSON ISO encoders/decoders. """
        import datetime
        import importlib
        import json

        schema = {
            "type": "record",
            "name": "TemporalRecord",
            "namespace": "example.logical",
            "fields": [
                {"name": "event_date", "type": {"type": "int", "logicalType": "date"}},
                {"name": "updated_at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
            ],
        }
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "issue-355-date-py-json")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        from avrotize.avrotopython import convert_avro_schema_to_python
        convert_avro_schema_to_python(
            schema, py_path, package_name="issue_355_date_json", dataclasses_json_annotation=True)

        generated_src = os.path.join(py_path, "src")
        sys.path.insert(0, generated_src)
        try:
            module = importlib.import_module("issue_355_date_json.example.logical")
            TemporalRecord = module.TemporalRecord
            record = TemporalRecord(
                event_date=datetime.date(2025, 1, 2),
                updated_at=datetime.datetime(2025, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
            )

            json_text = record.to_json()
            payload = json.loads(json_text)
            assert payload["event_date"] == "2025-01-02"
            assert payload["updated_at"] == "2025-01-02T03:04:05+00:00"

            round_tripped = TemporalRecord.from_json(json_text)
            assert round_tripped == record
        finally:
            sys.path.remove(generated_src)

    def test_issue_399_json_dictionary_entry_points_use_temporal_decoders(self):
        """JSON dictionaries must use the generated date/datetime decoders."""
        import datetime
        import json

        schema = {
            "type": "record",
            "name": "TemporalPayload",
            "namespace": "example.issue399",
            "fields": [
                {
                    "name": "required_at",
                    "type": {"type": "long", "logicalType": "timestamp-millis"},
                },
                {
                    "name": "optional_at",
                    "type": [
                        "null",
                        {"type": "long", "logicalType": "timestamp-micros"},
                    ],
                },
                {
                    "name": "event_date",
                    "type": {"type": "int", "logicalType": "date"},
                },
            ],
        }
        py_path = tempfile.mkdtemp(prefix="avrotize-issue399-")
        self.addCleanup(shutil.rmtree, py_path, True)

        from avrotize.avrotopython import convert_avro_schema_to_python
        convert_avro_schema_to_python(
            schema, py_path, package_name="issue_399_temporal",
            dataclasses_json_annotation=True)

        generated_src = os.path.join(py_path, "src")
        sys.path.insert(0, generated_src)
        self.addCleanup(sys.path.remove, generated_src)
        module = importlib.import_module(
            "issue_399_temporal.example.issue399.temporalpayload")
        self.addCleanup(
            lambda: [
                sys.modules.pop(name, None)
                for name in list(sys.modules)
                if name == "issue_399_temporal"
                or name.startswith("issue_399_temporal.")
            ])
        TemporalPayload = module.TemporalPayload

        expected = TemporalPayload(
            required_at=datetime.datetime(
                2026, 7, 14, 17, 30, 34, tzinfo=datetime.timezone.utc),
            optional_at=datetime.datetime(2026, 7, 14, 17, 31),
            event_date=datetime.date(2026, 7, 14),
        )
        encoded = expected.to_byte_array("application/json")
        decoded = json.loads(encoded)

        entry_points = {
            "from_data(bytes)": lambda data: TemporalPayload.from_data(
                json.dumps(data).encode("utf-8"), "application/json"),
            "from_data(dict)": lambda data: TemporalPayload.from_data(
                data, "application/json"),
            "from_serializer_dict": TemporalPayload.from_serializer_dict,
        }
        for label, load in entry_points.items():
            with self.subTest(entry_point=label):
                payload = dict(decoded)
                restored = load(payload)
                assert restored == expected
                assert isinstance(restored.required_at, datetime.datetime)
                assert isinstance(restored.optional_at, datetime.datetime)
                assert isinstance(restored.event_date, datetime.date)
                assert payload == decoded, \
                    f"{label} must not mutate the caller's dictionary"

        nullable = dict(decoded, optional_at=None)
        for label, load in entry_points.items():
            with self.subTest(entry_point=label, optional_at=None):
                assert load(dict(nullable)).optional_at is None

        malformed = dict(decoded, required_at="not-a-datetime")
        for label, load in entry_points.items():
            with self.subTest(entry_point=label, malformed=True):
                with self.assertRaises(ValueError):
                    load(dict(malformed))

    def test_issue_399_json_dictionary_entry_points_preserve_field_names(self):
        """Configured JSON names must survive decoder dispatch."""
        import datetime
        import json

        schema = {
            "type": "record",
            "name": "RenamedTemporal",
            "namespace": "example.issue399",
            "fields": [
                {
                    "name": "class",
                    "type": {"type": "long", "logicalType": "timestamp-millis"},
                },
                {"name": "label", "type": "string"},
            ],
        }
        py_path = tempfile.mkdtemp(prefix="avrotize-issue399-name-")
        self.addCleanup(shutil.rmtree, py_path, True)

        from avrotize.avrotopython import convert_avro_schema_to_python
        convert_avro_schema_to_python(
            schema, py_path, package_name="issue_399_names",
            dataclasses_json_annotation=True)

        generated_src = os.path.join(py_path, "src")
        sys.path.insert(0, generated_src)
        self.addCleanup(sys.path.remove, generated_src)
        module = importlib.import_module(
            "issue_399_names.example.issue399.renamedtemporal")
        self.addCleanup(
            lambda: [
                sys.modules.pop(name, None)
                for name in list(sys.modules)
                if name == "issue_399_names"
                or name.startswith("issue_399_names.")
            ])
        RenamedTemporal = module.RenamedTemporal

        value = datetime.datetime(
            2026, 7, 14, 17, 30, 34,
            tzinfo=datetime.timezone(datetime.timedelta(hours=8)))
        payload = {"class": value.isoformat(), "label": "station"}
        encoded = json.dumps(payload).encode("utf-8")

        from_bytes = RenamedTemporal.from_data(encoded, "application/json")
        from_dict = RenamedTemporal.from_data(dict(payload), "application/json")
        from_serializer = RenamedTemporal.from_serializer_dict(dict(payload))

        for restored in (from_bytes, from_dict, from_serializer):
            assert restored.class_ == value
            assert restored.label == "station"
            assert json.loads(restored.to_byte_array("application/json")) == payload

    def test_issue_466_date_json_entry_points_narrow_datetime_subclass(self):
        """A datetime value in an Avro date field must use the date wire format."""
        import datetime
        import gzip
        import json
        from marshmallow import ValidationError

        avro_path = os.path.join(
            os.getcwd(), "test", "avsc", "issue-466-date.avsc")
        py_path = tempfile.mkdtemp(prefix="avrotize-issue466-")
        self.addCleanup(shutil.rmtree, py_path, True)

        convert_avro_to_python(
            avro_path, py_path, package_name="issue_466_date",
            dataclasses_json_annotation=True)

        generated_src = os.path.join(py_path, "src")
        sys.path.insert(0, generated_src)
        self.addCleanup(sys.path.remove, generated_src)
        module = importlib.import_module(
            "issue_466_date.example.issue466.datepayload")
        self.addCleanup(
            lambda: [
                sys.modules.pop(name, None)
                for name in list(sys.modules)
                if name == "issue_466_date"
                or name.startswith("issue_466_date.")
            ])
        DatePayload = module.DatePayload

        updated_at = datetime.datetime(
            2026, 8, 27, 12, 34, 56, tzinfo=datetime.timezone.utc)
        expected_payload = {
            "class": "2026-08-27",
            "updated_at": "2026-08-27T12:34:56+00:00",
        }
        schema_payload = {
            "class_": expected_payload["class"],
            "updated_at": expected_payload["updated_at"],
        }

        for date_value in (
                datetime.date(2026, 8, 27),
                datetime.datetime(2026, 8, 27, 23, 59, 58)):
            with self.subTest(date_value_type=type(date_value).__name__):
                record = DatePayload(class_=date_value, updated_at=updated_at)
                json_bytes = record.to_byte_array("application/json")
                compressed = record.to_byte_array("application/json+gzip")

                producers = {
                    "to_dict": (record.to_dict(), expected_payload),
                    "to_json": (
                        json.loads(record.to_json()), expected_payload),
                    "schema.dump": (
                        DatePayload.schema().dump(record), schema_payload),
                    "schema.dumps": (
                        json.loads(DatePayload.schema().dumps(record)),
                        schema_payload),
                    "to_byte_array": (
                        json.loads(json_bytes), expected_payload),
                    "to_byte_array+gzip": (
                        json.loads(gzip.decompress(compressed)),
                        expected_payload),
                }
                for label, (payload, expected) in producers.items():
                    with self.subTest(producer=label):
                        assert payload == expected

                consumers = {
                    "from_dict": lambda: DatePayload.from_dict(
                        dict(expected_payload)),
                    "from_json": lambda: DatePayload.from_json(
                        json.dumps(expected_payload)),
                    "schema.load": lambda: DatePayload.schema().load(
                        dict(schema_payload)),
                    "schema.loads": lambda: DatePayload.schema().loads(
                        json.dumps(schema_payload)),
                    "from_data(str)": lambda: DatePayload.from_data(
                        json.dumps(expected_payload), "application/json"),
                    "from_data(bytes)": lambda: DatePayload.from_data(
                        json_bytes, "application/json"),
                    "from_data(dict)": lambda: DatePayload.from_data(
                        dict(expected_payload), "application/json"),
                    "from_data+gzip": lambda: DatePayload.from_data(
                        compressed, "application/json+gzip"),
                    "from_serializer_dict": lambda:
                        DatePayload.from_serializer_dict(
                            dict(expected_payload)),
                }
                for label, load in consumers.items():
                    with self.subTest(consumer=label):
                        restored = load()
                        assert restored.class_ == datetime.date(2026, 8, 27)
                        assert type(restored.class_) is datetime.date
                        assert restored.updated_at == updated_at
                        assert type(restored.updated_at) is datetime.datetime

        malformed = {
            "class": "not-a-date",
            "updated_at": expected_payload["updated_at"],
        }
        malformed_schema = {
            "class_": malformed["class"],
            "updated_at": malformed["updated_at"],
        }
        malformed_compressed = gzip.compress(
            json.dumps(malformed).encode("utf-8"))
        malformed_consumers = {
            "from_dict": lambda: DatePayload.from_dict(dict(malformed)),
            "from_json": lambda: DatePayload.from_json(json.dumps(malformed)),
            "schema.load": lambda: DatePayload.schema().load(
                dict(malformed_schema)),
            "schema.loads": lambda: DatePayload.schema().loads(
                json.dumps(malformed_schema)),
            "from_data(str)": lambda: DatePayload.from_data(
                json.dumps(malformed), "application/json"),
            "from_data(bytes)": lambda: DatePayload.from_data(
                json.dumps(malformed).encode("utf-8"), "application/json"),
            "from_data(dict)": lambda: DatePayload.from_data(
                dict(malformed), "application/json"),
            "from_data+gzip": lambda: DatePayload.from_data(
                malformed_compressed, "application/json+gzip"),
            "from_serializer_dict": lambda: DatePayload.from_serializer_dict(
                dict(malformed)),
        }
        for label, load in malformed_consumers.items():
            with self.subTest(consumer=label, malformed=True):
                with self.assertRaises((ValueError, ValidationError)):
                    load()

    def test_issue_402_to_byte_array_application_json_returns_bytes(self):
        """ Issue #402: to_byte_array('application/json') must return bytes, not str.

        The dataclasses-json branch previously returned the str from to_json()
        directly for plain 'application/json' (the encode-to-bytes step only ran
        for the '+gzip' path), violating the '-> bytes' contract and breaking
        from_data round-tripping and gzip. """
        import importlib
        schema = {
            "type": "record",
            "name": "Issue402Record",
            "namespace": "example.issue402",
            "fields": [
                {"name": "tenantid", "type": "string"},
                {"name": "count", "type": "int"},
            ],
        }
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "issue-402-py-json")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        from avrotize.avrotopython import convert_avro_schema_to_python
        convert_avro_schema_to_python(
            schema, py_path, package_name="issue_402_json", dataclasses_json_annotation=True)

        generated_src = os.path.join(py_path, "src")
        sys.path.insert(0, generated_src)
        try:
            module = importlib.import_module("issue_402_json.example.issue402")
            Issue402Record = module.Issue402Record
            record = Issue402Record(tenantid="acme", count=7)

            payload = record.to_byte_array("application/json")
            assert isinstance(payload, bytes), f"expected bytes, got {type(payload).__name__}"

            round_tripped = Issue402Record.from_data(payload, "application/json")
            assert round_tripped == record
        finally:
            sys.path.remove(generated_src)

    def test_xml_annotation_round_trip_with_schema_metadata(self):
        """Generated Avro classes honor XML names, namespaces, kinds, and gzip."""
        import gzip
        import xml.etree.ElementTree as ET
        from avrotize.avrotopython import convert_avro_schema_to_python

        schema = {
            "type": "record",
            "name": "Order",
            "namespace": "example.xml",
            "xmlns": "urn:avrotize:test",
            "altnames": {"xml": "purchase-order"},
            "fields": [
                {"name": "id", "type": "string", "xmlkind": "attribute",
                 "altnames": {"xml": "order-id"}},
                {"name": "note", "type": ["null", "string"], "default": None,
                 "altnames": {"xml": "comment"}},
                {"name": "status", "type": {"type": "enum", "name": "Status",
                 "altnames": {"xml": "order-status"}, "symbols": ["NEW", "DONE"],
                 "altenums": {"xml": {"NEW": "new-order"}}}},
                {"name": "tags", "type": {"type": "array", "items": "string"}},
                {"name": "choice", "type": ["int", "string"]},
                {"name": "properties", "type": {"type": "map", "values": "int"}},
                {"name": "child", "type": {"type": "record", "name": "Child",
                 "xmlns": "urn:avrotize:child",
                 "fields": [{"name": "value", "type": "int"}]}},
            ],
        }
        output_dir = os.path.join(tempfile.gettempdir(), "avrotize", "issue-408-a2py-xml")
        shutil.rmtree(output_dir, ignore_errors=True)
        convert_avro_schema_to_python(
            schema, output_dir, package_name="issue_408_a2py", xml_annotation=True,
            dataclasses_json_annotation=True, avro_annotation=True)

        generated_src = os.path.join(output_dir, "src")
        for root, _dirs, files in os.walk(generated_src):
            for filename in files:
                if filename.endswith(".py"):
                    generated_file = os.path.join(root, filename)
                    with open(generated_file, encoding="utf-8") as source:
                        compile(source.read(), generated_file, "exec")

        sys.path.insert(0, generated_src)
        try:
            Order = importlib.import_module("issue_408_a2py.example.xml.order").Order
            Child = importlib.import_module("issue_408_a2py.example.xml.child").Child
            Status = importlib.import_module("issue_408_a2py.example.xml.status").Status
            value = Order(id="A-1", note=None, status=Status.NEW, tags=["red", "blue"],
                          choice="selected", properties={"priority": 3}, child=Child(value=7))

            payload = value.to_byte_array("application/xml")
            root = ET.fromstring(payload)
            assert root.tag == "{urn:avrotize:test}purchase-order"
            assert root.attrib == {"order-id": "A-1"}
            assert root.find("{urn:avrotize:test}comment") is None
            assert [node.text for node in root.findall("{urn:avrotize:test}tags")] == ["red", "blue"]
            assert root.find("{urn:avrotize:test}choice").text == "selected"
            assert root.find("{urn:avrotize:test}status").text == "new-order"
            map_item = root.find("{urn:avrotize:test}properties/{urn:avrotize:test}item")
            assert map_item.attrib == {"key": "priority"} and map_item.text == "3"
            assert root.find("{urn:avrotize:child}child/{urn:avrotize:child}value").text == "7"
            assert Status.__xml_name__ == "order-status"
            id_metadata = Order.__dataclass_fields__["id"].metadata
            assert id_metadata["name"] == "order-id"
            assert id_metadata["type"] == "Attribute"
            order_source = os.path.join(generated_src, "issue_408_a2py", "example", "xml", "order.py")
            with open(order_source, encoding="utf-8") as source:
                generated_code = source.read()
            assert "XMLFields" not in generated_code
            assert "_to_xml_element" not in generated_code
            assert "from issue_408_a2py.xml_runtime import parse_xml, serialize_xml" in generated_code
            runtime_path = os.path.join(generated_src, "issue_408_a2py", "xml_runtime.py")
            assert os.path.exists(runtime_path)
            with open(runtime_path, encoding="utf-8") as runtime:
                runtime_code = runtime.read()
            assert "XmlParser" in runtime_code and "XmlSerializer" in runtime_code
            assert "xml.etree" not in runtime_code
            with open(os.path.join(output_dir, "pyproject.toml"), encoding="utf-8") as project:
                assert 'xsdata = "^26.2"' in project.read()
            assert Order.from_data(payload, "application/xml") == value
            assert Order.from_data(value.to_byte_array("application/json"), "application/json") == value
            assert Order.from_data(value.to_byte_array("avro/binary"), "avro/binary") == value

            compressed = value.to_byte_array("text/xml+gzip")
            assert gzip.decompress(compressed).startswith(b"<?xml")
            assert Order.from_data(compressed, "text/xml+gzip") == value
        finally:
            sys.path.remove(generated_src)
            for module_name in list(sys.modules):
                if module_name == "issue_408_a2py" or module_name.startswith("issue_408_a2py."):
                    sys.modules.pop(module_name, None)

    def test_convert_address_avsc_to_python_avro(self):
        """ Test converting an address.avsc file to Python with avro annotation """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "address.avsc")
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "address-py-avro")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        convert_avro_to_python(avro_path, py_path, avro_annotation=True)
        new_env = os.environ.copy()
        new_env['PYTHONPATH'] = py_path
        assert subprocess.check_call(
            ['python', '-m', 'pytest'], cwd=py_path, env=new_env, stdout=sys.stdout, stderr=sys.stderr, shell=True) == 0

    def test_convert_telemetry_avsc_to_python(self):
        """ Test converting a telemetry.avsc file to Python """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "telemetry.avsc")
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "telemetry-py")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        convert_avro_to_python(avro_path, py_path, dataclasses_json_annotation=True, avro_annotation=True)
        new_env = os.environ.copy()
        new_env['PYTHONPATH'] = py_path
        assert subprocess.check_call(
            ['python', '-m', 'pytest'], cwd=py_path, env=new_env, stdout=sys.stdout, stderr=sys.stderr, shell=True) == 0
        
    def test_convert_enumfield_avsc_to_python(self):
        """ Test converting a enumfield.avsc file to Python """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "enumfield.avsc")
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "enumfield-py")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        convert_avro_to_python(avro_path, py_path, dataclasses_json_annotation=True, avro_annotation=True)
        new_env = os.environ.copy()
        new_env['PYTHONPATH'] = py_path
        assert subprocess.check_call(
            ['python', '-m', 'pytest'], cwd=py_path, env=new_env, stdout=sys.stdout, stderr=sys.stderr, shell=True) == 0
        
    def test_convert_enumfield_ordinals_avsc_to_python(self):
        """ Test converting a enumfield-ordinal.avsc file to Python """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "enumfield-ordinals.avsc")
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "enumfield-ordinals-py")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        convert_avro_to_python(avro_path, py_path, dataclasses_json_annotation=True, avro_annotation=True)
        new_env = os.environ.copy()
        new_env['PYTHONPATH'] = py_path
        assert subprocess.check_call(
            ['python', '-m', 'pytest'], cwd=py_path, env=new_env, stdout=sys.stdout, stderr=sys.stderr, shell=True) == 0

    def test_enum_symbols_that_are_not_python_identifiers_are_importable(self):
        """ Test Avro enum symbols are valid Python member names while preserving values """
        schema = {
            "type": "enum",
            "name": "StatusEnum",
            "namespace": "example.issue354",
            "symbols": ["0", "1", "3D", "VALUE_3D", "in-progress", "class"]
        }
        py_path = os.path.join(os.getcwd(), "test", "output", "issue354-enum-symbols-py")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        try:
            from avrotize.avrotopython import convert_avro_schema_to_python
            convert_avro_schema_to_python(schema, py_path, package_name="issue354")

            enum_file = os.path.join(py_path, "src", "issue354", "example", "issue354", "statusenum.py")
            with open(enum_file, "r", encoding="utf-8") as file:
                enum_source = file.read()
            compile(enum_source, enum_file, "exec")

            sys.path.insert(0, os.path.join(py_path, "src"))
            try:
                module = importlib.import_module("issue354.example.issue354.statusenum")
                StatusEnum = module.StatusEnum
                assert [member.value for member in StatusEnum] == schema["symbols"]
            finally:
                sys.path.remove(os.path.join(py_path, "src"))
                sys.modules.pop("issue354", None)
                sys.modules.pop("issue354.example", None)
                sys.modules.pop("issue354.example.issue354", None)
                sys.modules.pop("issue354.example.issue354.statusenum", None)
        finally:
            shutil.rmtree(py_path, ignore_errors=True)

    def test_convert_feeditem_avsc_to_python(self):
        """ Test converting a enumfield-ordinal.avsc file to Python """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "feeditem.avsc")
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "feeditem-py")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        convert_avro_to_python(avro_path, py_path, dataclasses_json_annotation=True, avro_annotation=True)
        new_env = os.environ.copy()
        new_env['PYTHONPATH'] = py_path
        assert subprocess.check_call(
            ['python', '-m', 'pytest'], cwd=py_path, env=new_env, stdout=sys.stdout, stderr=sys.stderr, shell=True) == 0

    def test_convert_jfrog_pipelines_jsons_to_avro_to_python(self):
        """ Test converting a jfrog-pipelines.json file to Python """
        cwd = getcwd()
        jsons_path = path.join(cwd, "test", "jsons", "jfrog-pipelines.json")
        avro_path = path.join(tempfile.gettempdir(), "avrotize", "jfrog-pipelines.avsc")
        py_path = path.join(tempfile.gettempdir(), "avrotize", "jfrog-pipelines-py")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        convert_jsons_to_avro(jsons_path, avro_path)
        convert_avro_to_python(avro_path, py_path, dataclasses_json_annotation=True, avro_annotation=True)
        new_env = os.environ.copy()
        new_env['PYTHONPATH'] = py_path
        
        assert subprocess.check_call(
            ['python', '-m', 'pytest'], cwd=py_path, env=new_env, stdout=sys.stdout, stderr=sys.stderr, shell=True) == 0

    def test_init_py_exports_class_names(self):
        """ Test that __init__.py files correctly export PascalCase class names, not just module names """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "address.avsc")
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "address-py-init-test")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        convert_avro_to_python(avro_path, py_path)
        
        # Test 1: Verify __init__.py exists and contains correct imports
        init_file = os.path.join(py_path, "src", "address", "example", "com", "__init__.py")
        assert os.path.exists(init_file), f"__init__.py not found at {init_file}"
        
        with open(init_file, 'r', encoding='utf-8') as f:
            init_content = f.read()
            # Should import PascalCase class name, not lowercase module name
            assert "from .record import Record" in init_content, \
                f"Expected 'from .record import Record' in __init__.py, got: {init_content}"
            assert '__all__ = ["Record"]' in init_content, \
                f"Expected '__all__ = [\"Record\"]' in __init__.py, got: {init_content}"
        
        # Test 2: Verify no erroneous subdirectory was created
        record_dir = os.path.join(py_path, "src", "address", "example", "com", "record")
        assert not os.path.exists(record_dir), \
            f"Erroneous 'record' directory should not exist at {record_dir}"
        
        # Test 3: Verify the module file exists
        record_file = os.path.join(py_path, "src", "address", "example", "com", "record.py")
        assert os.path.exists(record_file), f"Module file not found at {record_file}"
        
        # Test 4: Verify we can actually import the class using the package
        # This is the critical test - it must work for end users
        new_env = os.environ.copy()
        new_env['PYTHONPATH'] = os.path.join(py_path, 'src')
        
        test_import_script = os.path.join(py_path, "test_import.py")
        with open(test_import_script, 'w', encoding='utf-8') as f:
            f.write("""
# Test direct class import from package
from address.example.com import Record

# Verify it's the actual class, not a module
assert hasattr(Record, '__dataclass_fields__'), "Record should be a dataclass"
assert Record.__name__ == 'Record', f"Expected class name 'Record', got {Record.__name__}"

# Test instantiation
try:
    instance = Record(
        type='address',
        postOfficeBox=None,
        extendedAddress=None,
        streetAddress='123 Main St',
        locality='Springfield',
        region='IL',
        postalCode='62701',
        countryName='USA'
    )
    assert instance.locality == 'Springfield', "Instance creation failed"
    print("SUCCESS: All import and class tests passed!")
except Exception as e:
    print(f"FAILED: {e}")
    raise
""")
        
        result = subprocess.run(
            [sys.executable, test_import_script],
            cwd=py_path,
            env=new_env,
            capture_output=True,
            text=True
        )
        
        assert result.returncode == 0, \
            f"Import test failed with code {result.returncode}.\nStdout: {result.stdout}\nStderr: {result.stderr}"
        assert "SUCCESS" in result.stdout, \
            f"Expected success message in output, got: {result.stdout}"

    def test_pyproject_toml_package_name_case_sensitivity(self):
        """ Test that pyproject.toml package name is lowercase to match directory structure """
        from avrotize.avrotopython import convert_avro_schema_to_python
        
        # Create a test schema
        test_schema = {
            'type': 'record',
            'name': 'TestRecord',
            'namespace': 'com.example',
            'fields': [
                {'name': 'id', 'type': 'string'},
                {'name': 'value', 'type': 'int'}
            ]
        }
        
        # Use a package name with mixed case to test the fix
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "case-sensitivity-test")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)
        
        # Generate with mixed case package name
        convert_avro_schema_to_python(test_schema, py_path, package_name='test_MixedCase_pyData')
        
        # Check the generated pyproject.toml
        pyproject_path = os.path.join(py_path, 'pyproject.toml')
        assert os.path.exists(pyproject_path), "pyproject.toml should exist"
        
        with open(pyproject_path, 'r', encoding='utf-8') as f:
            content = f.read()
            
            # The package name in the packages list should be lowercase
            assert 'include = "test_mixedcase_pydata"' in content, \
                f"Package name in pyproject.toml should be lowercase. Content: {content}"
            
            # Verify the actual directory matches
            expected_dir = os.path.join(py_path, 'src', 'test_mixedcase_pydata')
            assert os.path.exists(expected_dir), \
                f"Expected directory {expected_dir} should exist"
            
        # Verify Poetry can process this (if Poetry is available)
        try:
            result = subprocess.run(
                ['poetry', 'check'],
                cwd=py_path,
                capture_output=True,
                text=True,
                timeout=10
            )
            # If poetry is available, it should validate successfully
            assert result.returncode == 0, \
                f"Poetry validation failed: {result.stderr}"
        except (FileNotFoundError, subprocess.TimeoutExpired):
            # Poetry not available or timeout, skip this check
            pass

    def test_no_double_test_prefix_when_package_starts_with_test(self):
        """
        Regression test: Verify that test file names don't get a double test_ prefix
        when the package already starts with test_.
        
        This prevents errors like:
        ModuleNotFoundError: No module named 'test_test_kafkaproducer_...'
        """
        from avrotize.avrotopython import AvroToPython
        import tempfile
        import shutil
        
        # Create a test output directory
        output_dir = os.path.join(tempfile.gettempdir(), "avrotize", "test_prefix_check")
        if os.path.exists(output_dir):
            shutil.rmtree(output_dir, ignore_errors=True)
        os.makedirs(output_dir, exist_ok=True)
        
        try:
            # Use a package name that already starts with 'test_' like xregistry-codegen does
            converter = AvroToPython(
                base_package='test_kafkaproducer_data',
                dataclasses_json_annotation=True
            )
            converter.output_dir = output_dir
            converter.generated_types = {}
            
            # Generate test file with package already having test_ prefix
            converter.generate_test_class(
                package_name='test_kafkaproducer_data.MyEvent',
                class_name='MyEvent',
                fields=[{'name': 'value', 'type': 'str', 'test_value': "'test'"}],
                import_types=set()
            )
            
            # Verify the test file was created without double test_ prefix
            test_file_path = os.path.join(output_dir, "tests", "test_kafkaproducer_data_myevent.py")
            assert os.path.exists(test_file_path), \
                f"Expected test file at {test_file_path}, should not have double test_ prefix"
            
            # Verify the double-prefixed file does NOT exist
            wrong_file_path = os.path.join(output_dir, "tests", "test_test_kafkaproducer_data_myevent.py")
            assert not os.path.exists(wrong_file_path), \
                f"Found file with double test_ prefix at {wrong_file_path}"
            
            # Also verify the content of the generated test file has correct imports
            with open(test_file_path, 'r', encoding='utf-8') as f:
                content = f.read()
            
            # Verify there's no double test_ prefix in import statements
            assert 'test_test_' not in content, \
                f"Found double test_ prefix in generated test file content"
                
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)

    def test_no_double_test_prefix_in_import_types(self):
        """
        Regression test: Verify that import statements for dependent types 
        don't get a double test_ prefix when the package already starts with test_.
        
        This tests the template logic that generates imports like:
        from test_mypackage_myclass import Test_MyClass
        
        Not:
        from test_test_mypackage_myclass import Test_MyClass
        """
        from avrotize.avrotopython import AvroToPython
        import tempfile
        import shutil
        
        # Create a test output directory
        output_dir = os.path.join(tempfile.gettempdir(), "avrotize", "test_import_prefix_check")
        if os.path.exists(output_dir):
            shutil.rmtree(output_dir, ignore_errors=True)
        os.makedirs(output_dir, exist_ok=True)
        
        try:
            # Use a package name that already starts with 'test_'
            converter = AvroToPython(
                base_package='test_producer_data',
                dataclasses_json_annotation=True
            )
            converter.output_dir = output_dir
            converter.generated_types = {
                'test_producer_data.BaseEvent': 'class'  # Simulate a dependent type
            }
            
            # Generate test file with import_types that has test_ prefix
            import_types = {'test_producer_data.BaseEvent'}
            converter.generate_test_class(
                package_name='test_producer_data.DerivedEvent',
                class_name='DerivedEvent',
                fields=[{'name': 'value', 'type': 'str', 'test_value': "'test'"}],
                import_types=import_types
            )
            
            # Check the generated file content
            test_file_path = os.path.join(output_dir, "tests", "test_producer_data_derivedevent.py")
            assert os.path.exists(test_file_path), f"Expected test file at {test_file_path}"
            
            with open(test_file_path, 'r', encoding='utf-8') as f:
                content = f.read()
            
            # The import should be: from test_producer_data_baseevent import Test_BaseEvent
            # NOT: from test_test_producer_data_baseevent import Test_BaseEvent
            # The template uses import_type.split('.')[:-1] to get the package path,
            # which for 'test_producer_data.BaseEvent' becomes 'test_producer_data'
            # Since it starts with 'test_', no additional prefix is added
            assert 'from test_producer_data import Test_BaseEvent' in content, \
                f"Expected correct import statement in test file, got:\n{content}"
            assert 'test_test_' not in content, \
                f"Found double test_ prefix in import statement:\n{content}"
                
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)

    def test_gzip_compression_json(self):
        """ Test that gzip compression works correctly with JSON content type """
        import gzip
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "address.avsc")
        py_path = os.path.join(tempfile.gettempdir(), "avrotize", "address-py-gzip-test")
        if os.path.exists(py_path):
            shutil.rmtree(py_path, ignore_errors=True)
        os.makedirs(py_path, exist_ok=True)

        # Generate Python code with both JSON and Avro support
        convert_avro_to_python(avro_path, py_path, dataclasses_json_annotation=True, avro_annotation=True)
        
        # Add test directory to Python path
        new_env = os.environ.copy()
        new_env['PYTHONPATH'] = os.path.join(py_path, 'src')
        new_env['PYTHONIOENCODING'] = 'utf-8'
        
        # Create test script
        test_script = os.path.join(py_path, "test_compression.py")
        with open(test_script, 'w', encoding='utf-8') as f:
            f.write("""
import gzip
import io
from address.example.com import Record

# Create a test record
record = Record(
    type='address',
    postOfficeBox=None,
    extendedAddress=None,
    streetAddress='123 Main St',
    locality='Springfield',
    region='IL',
    postalCode='62701',
    countryName='USA'
)

# Test 1: JSON serialization without compression
print("Test 1: JSON serialization without compression")
json_bytes = record.to_byte_array('application/json')
assert isinstance(json_bytes, (bytes, str)), "JSON serialization should return bytes or str"
print(f"  ✓ JSON serialization works: {len(json_bytes)} bytes")

# Test 2: JSON serialization with gzip compression
print("Test 2: JSON serialization with gzip compression")
json_gzip_bytes = record.to_byte_array('application/json+gzip')
assert isinstance(json_gzip_bytes, bytes), "Compressed data should be bytes"
print(f"  ✓ JSON+gzip serialization works: {len(json_gzip_bytes)} bytes")

# Test 3: Verify compression actually happened
if isinstance(json_bytes, str):
    json_bytes_len = len(json_bytes.encode('utf-8'))
else:
    json_bytes_len = len(json_bytes)
print(f"  Uncompressed: {json_bytes_len} bytes, Compressed: {len(json_gzip_bytes)} bytes")
# Compressed should typically be smaller, but with small data it might be larger due to gzip overhead
# Just verify the data is actually gzip-compressed by checking the magic number
assert json_gzip_bytes[:2] == bytes([0x1f, 0x8b]), "Data should be gzip compressed (magic number check)"
print(f"  ✓ Data is gzip compressed")

# Test 4: Verify we can decompress the data manually
with gzip.GzipFile(fileobj=io.BytesIO(json_gzip_bytes), mode='rb') as gf:
    decompressed = gf.read()
    print(f"  ✓ Manual decompression successful: {len(decompressed)} bytes")

# Test 5: Round-trip test - serialize with compression, deserialize with compression
print("Test 3: Round-trip with compression")
record2 = Record.from_data(json_gzip_bytes, 'application/json+gzip')
assert record2 is not None, "Deserialization should return a record"
assert record2.locality == 'Springfield', f"Expected locality='Springfield', got '{record2.locality}'"
assert record2.streetAddress == '123 Main St', f"Expected streetAddress='123 Main St', got '{record2.streetAddress}'"
print(f"  ✓ Round-trip successful")

# Test 6: Avro binary with gzip compression
print("Test 4: Avro binary with gzip compression")
avro_gzip_bytes = record.to_byte_array('avro/binary+gzip')
assert isinstance(avro_gzip_bytes, bytes), "Compressed Avro should be bytes"
assert avro_gzip_bytes[:2] == bytes([0x1f, 0x8b]), "Avro data should be gzip compressed"
print(f"  ✓ Avro+gzip serialization works: {len(avro_gzip_bytes)} bytes")

# Test 7: Round-trip test with Avro + gzip
print("Test 5: Round-trip with Avro + gzip")
record3 = Record.from_data(avro_gzip_bytes, 'avro/binary+gzip')
assert record3 is not None, "Avro deserialization should return a record"
assert record3.locality == 'Springfield', f"Expected locality='Springfield', got '{record3.locality}'"
assert record3.streetAddress == '123 Main St', f"Expected streetAddress='123 Main St', got '{record3.streetAddress}'"
print(f"  ✓ Avro round-trip successful")

# Test 8: Test alternative Avro content type with gzip
print("Test 6: Alternative Avro content type with gzip")
avro_alt_gzip_bytes = record.to_byte_array('application/vnd.apache.avro+avro+gzip')
assert isinstance(avro_alt_gzip_bytes, bytes), "Compressed Avro should be bytes"
assert avro_alt_gzip_bytes[:2] == bytes([0x1f, 0x8b]), "Avro data should be gzip compressed"
record4 = Record.from_data(avro_alt_gzip_bytes, 'application/vnd.apache.avro+avro+gzip')
assert record4.locality == 'Springfield', f"Expected locality='Springfield', got '{record4.locality}'"
print(f"  ✓ Alternative Avro content type with gzip works")

print("\\nAll compression tests passed! ✓")
""")
        
        # Run the test script
        result = subprocess.run(
            [sys.executable, test_script],
            cwd=py_path,
            env=new_env,
            capture_output=True,
            text=True
        )
        
        assert result.returncode == 0, \
            f"Compression test failed with code {result.returncode}.\\nStdout: {result.stdout}\\nStderr: {result.stderr}"
        assert "All compression tests passed" in result.stdout, \
            f"Expected success message in output, got: {result.stdout}"
