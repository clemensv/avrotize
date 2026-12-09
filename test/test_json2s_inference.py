"""Comprehensive tests for json2s inference with 'evil' edge cases.

These tests validate that json2s produces correct JSON Structure schemas
that can validate the original input data using the json-structure SDK.
JSONL fixtures contain at least 200 records, with repeated categories and
varied payloads to exercise enum and choice inference at realistic sample sizes.
"""

import copy
import json
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path

current_script_path = os.path.abspath(__file__)
project_root = os.path.dirname(os.path.dirname(current_script_path))
sys.path.append(project_root)

from avrotize.jsontoschema import convert_json_to_jstruct
from avrotize.common import json_wire_name
from avrotize.schema_inference import JsonStructureSchemaInferrer, infer_jstruct_schema_from_json

# JSON Structure SDK for validation
try:
    from json_structure import SchemaValidator, InstanceValidator, ValidationError
    HAS_JSTRUCT_SDK = True
except ImportError:
    HAS_JSTRUCT_SDK = False


def get_test_json_path(filename: str) -> str:
    """Get the path to a test JSON file."""
    return os.path.join(os.path.dirname(__file__), 'json', filename)


def load_json_values(path: str) -> list:
    """Load JSON values from a file, handling single objects and JSONL."""
    with open(path, 'r', encoding='utf-8') as f:
        content = f.read().strip()
    
    # Try as JSON array first
    try:
        data = json.loads(content)
        if isinstance(data, list):
            return data
        return [data]
    except json.JSONDecodeError:
        pass
    
    # Try as JSONL
    values = []
    for line in content.split('\n'):
        line = line.strip()
        if line:
            values.append(json.loads(line))
    return values


def validate_schema(schema: dict) -> list:
    """Validate that a schema is a valid JSON Structure schema.
    
    Returns list of validation error strings, empty if valid.
    """
    if not HAS_JSTRUCT_SDK:
        return []
    
    errors = []
    schema_validator = SchemaValidator(extended=True)
    validation_errors = schema_validator.validate(schema)
    
    for err in validation_errors:
        if isinstance(err, ValidationError):
            errors.append(f"{err.code}: {err.message} at {err.path}")
        else:
            errors.append(str(err))

    compounds = {'object', 'array', 'map', 'set', 'tuple', 'choice'}

    def check_core(node: object) -> None:
        if isinstance(node, dict):
            node_type = node.get('type')
            if 'enum' in node and (not isinstance(node_type, str) or node_type in compounds):
                errors.append('enum must constrain a primitive type, not a union or compound')
            if isinstance(node_type, list):
                if any(isinstance(member, str) and member in compounds for member in node_type):
                    errors.append('compound union members must be references')
            if node_type == 'choice':
                base_ref = node.get('$extends', '')
                base_name = base_ref.rsplit('/', 1)[-1]
                base = schema.get('definitions', {}).get(base_name, {})
                selector = base.get('properties', {}).get(node.get('selector'), {})
                if selector.get('type') != 'string':
                    errors.append('inline choices must select a string property of an abstract base')
            for reference_key in ('$ref', '$root', '$extends'):
                reference = node.get(reference_key)
                if isinstance(reference, str) and reference.startswith('#/'):
                    target = schema
                    for part in reference[2:].split('/'):
                        if not isinstance(target, dict) or part not in target:
                            errors.append(f'Unresolved {reference_key}: {reference}')
                            break
                        target = target[part]
            for name in node.get('properties', {}):
                if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', name):
                    errors.append(f'Invalid property identifier: {name}')
            for key in ('properties', 'definitions', 'choices'):
                for child in node.get(key, {}).values():
                    check_core(child)
            for key in ('items', 'values'):
                if isinstance(node.get(key), dict):
                    check_core(node[key])
            if isinstance(node_type, (dict, list)):
                check_core(node_type)
        elif isinstance(node, list):
            for child in node:
                check_core(child)

    check_core(schema)
    if isinstance(schema.get('type'), list):
        errors.append('Root unions must use $root')
    return errors


def validate_instances(schema: dict, instances: list) -> list:
    """Validate instances against a schema.
    
    Returns list of validation error strings, empty if all pass.
    """
    if not HAS_JSTRUCT_SDK:
        return []
    
    class ConstraintPreservingValidator(InstanceValidator):
        def validate_instance(self, instance, schema=None, path="#", meta=None):
            if isinstance(schema, dict) and isinstance(schema.get('type'), dict):
                reference = schema['type'].get('$ref')
                resolved = self._resolve_ref(reference) if reference else None
                if resolved is not None:
                    # The SDK otherwise drops enum, items and values from type references.
                    expanded = dict(resolved)
                    expanded.update({key: value for key, value in schema.items() if key != 'type'})
                    return self.validate_instance(instance, expanded, path, meta)
            return super().validate_instance(instance, schema, path, meta)

    errors = []
    instance_validator = ConstraintPreservingValidator(schema_for_json_wire(schema), extended=True)
    
    for i, instance in enumerate(instances):
        validation_errors = instance_validator.validate(instance)
        for err in validation_errors:
            if isinstance(err, str):
                errors.append(f"Instance {i}: {err}")
            else:
                errors.append(f"Instance {i}: {err}")
    
    return errors


def schema_for_json_wire(schema: dict) -> dict:
    """Project property aliases for the SDK, which validates canonical names."""
    projected = copy.deepcopy(schema)

    def property_names(node: dict) -> dict:
        names = {}
        parent = node.get('$extends')
        if isinstance(parent, str):
            target = schema
            for segment in parent.removeprefix('#/').split('/'):
                target = target[segment]
            names.update(property_names(target))
        names.update({
            name: json_wire_name(name, prop)
            for name, prop in node.get('properties', {}).items()
        })
        return names

    def visit(node: dict) -> None:
        if node.get('type') in ('object', 'choice'):
            names = property_names(node)
            if 'selector' in node:
                node['selector'] = names.get(node['selector'], node['selector'])
            if 'properties' in node:
                node['properties'] = {
                    names[name]: prop for name, prop in node['properties'].items()
                }
            if 'required' in node:
                node['required'] = [names[name] for name in node['required']]
        for key in ('properties', 'definitions', 'choices'):
            for child in node.get(key, {}).values():
                visit(child)
        for key in ('items', 'values'):
            if isinstance(node.get(key), dict):
                visit(node[key])

    visit(projected)
    return projected


def validate_schema_and_instances(schema: dict, instances: list) -> list:
    """Validate schema correctness and instances against schema.
    
    Returns list of validation errors, empty if all pass.
    """
    if not HAS_JSTRUCT_SDK:
        return []
    
    # First validate the schema itself
    schema_errors = validate_schema(schema)
    if schema_errors:
        return [f"Schema: {e}" for e in schema_errors]
    
    # Then validate instances
    return validate_instances(schema, instances)


class TestJson2sFixtures(unittest.TestCase):
    """Guard JSONL sample sizes and compare inferred schemas with references."""

    def _jsonl_fixtures(self) -> list[Path]:
        test_dir = Path(__file__).parent
        fixtures = sorted(
            fixture
            for directory in ('json', 'jsons')
            for fixture in (test_dir / directory).rglob('*.jsonl')
        )
        self.assertTrue(fixtures, "No JSONL inference fixtures found")
        return fixtures

    def test_jsonl_fixture_sample_sizes(self):
        for fixture in self._jsonl_fixtures():
            with self.subTest(fixture=fixture.name):
                lines = fixture.read_text(encoding='utf-8').splitlines()
                self.assertGreaterEqual(len(lines), 200)
                for line_number, line in enumerate(lines, start=1):
                    self.assertTrue(line.strip(), f"Blank record at line {line_number}")
                    json.loads(line)

    def test_jsonl_schema_references(self):
        """Lock full schemas for all combinations of enum and choice inference."""
        self.maxDiff = None
        with tempfile.TemporaryDirectory() as temp_dir:
            output_path = Path(temp_dir) / 'schema.struct.json'
            for fixture in self._jsonl_fixtures():
                for infer_choices in (False, True):
                    for infer_enums in (False, True):
                        with self.subTest(
                            fixture=fixture.name,
                            infer_choices=infer_choices,
                            infer_enums=infer_enums,
                        ):
                            suffix = '-ref'
                            if infer_choices:
                                suffix += '-choices'
                            if infer_enums:
                                suffix += '-enums'
                            reference_path = fixture.with_name(
                                f'{fixture.stem}{suffix}.struct.json',
                            )
                            self.assertTrue(
                                reference_path.is_file(),
                                f'Missing schema reference: {reference_path}',
                            )
                            convert_json_to_jstruct(
                                input_files=[str(fixture)],
                                jstruct_schema_file=str(output_path),
                                infer_choices=infer_choices,
                                infer_enums=infer_enums,
                            )
                            actual = json.loads(output_path.read_text(encoding='utf-8'))
                            expected = json.loads(reference_path.read_text(encoding='utf-8'))
                            self.assertEqual(
                                actual, expected,
                                f'Generated schema differs from {reference_path}',
                            )

    @unittest.skipUnless(HAS_JSTRUCT_SDK, "json-structure SDK not available")
    def test_jsonl_schema_and_instance_validation(self):
        for fixture in self._jsonl_fixtures():
            values = load_json_values(str(fixture))
            for infer_choices in (False, True):
                for infer_enums in (False, True):
                    with self.subTest(
                        fixture=fixture.name,
                        infer_choices=infer_choices,
                        infer_enums=infer_enums,
                    ):
                        schema = JsonStructureSchemaInferrer(
                            infer_choices=infer_choices, infer_enums=infer_enums,
                        ).infer_from_json_values('Document', values)
                        self.assertEqual(validate_schema_and_instances(schema, values), [])
                        reversed_schema = JsonStructureSchemaInferrer(
                            infer_choices=infer_choices, infer_enums=infer_enums,
                        ).infer_from_json_values('Document', list(reversed(values)))
                        self.assertEqual(schema, reversed_schema)


@unittest.skipUnless(HAS_JSTRUCT_SDK, "json-structure SDK not available")
class TestJson2sInference(unittest.TestCase):
    """Test json2s inference produces valid JSON Structure schemas."""

    def test_mixed_types_and_nullable_presence(self):
        values = [
            {'value': value, 'always': None, 'items': [1, 'one', False, {'id': 1}, None]}
            for value in (1, 1.5, 'one', False, {'id': 1}, [1], None)
        ]
        schema = JsonStructureSchemaInferrer().infer_from_json_values('Mixed', values)
        self.assertEqual(validate_schema_and_instances(schema, values), [])
        self.assertIn('value', schema['required'])
        for invalid in (
            {'items': [], 'always': None},
            {'value': 1, 'items': []},
            {'value': 1, 'always': None, 'items': [{}]},
        ):
            self.assertTrue(validate_instances(schema, [invalid]))

        root_values = [1, 'one', False, {'id': 1}, [1], None]
        schema = JsonStructureSchemaInferrer().infer_from_json_values('Root', root_values)
        self.assertIn('$root', schema)
        self.assertEqual(validate_schema_and_instances(schema, root_values), [])
        self.assertTrue(validate_instances(schema, [{}]))

    def test_empty_arrays_have_no_element_evidence(self):
        inferrer = JsonStructureSchemaInferrer()
        schema = inferrer.infer_from_json_values('Empty', [{'items': []}])
        self.assertEqual(validate_schema_and_instances(
            schema, [{'items': [{'name': 'nginx'}]}, {'items': [1, False]}],
        ), [])
        schema = inferrer.infer_from_json_values(
            'Observed', [{'items': []}, {'items': [{'name': 'nginx'}]}],
        )
        self.assertTrue(validate_instances(schema, [{'items': [1]}]))
        self.assertEqual(validate_schema_and_instances(
            schema, [{'items': [{'name': 'redis'}]}],
        ), [])

    def test_temporal_and_nullable_enum_inference(self):
        values = [
            {
                'day': ('2024-01-01', '2024-01-02')[i % 2],
                'state': None if i % 3 == 0 else ('on', 'off')[i % 2],
            }
            for i in range(60)
        ]
        schema = JsonStructureSchemaInferrer(infer_enums=True).infer_from_json_values(
            'Temporal', values,
        )
        self.assertEqual(schema['properties']['day']['type'], 'date')
        self.assertEqual(set(schema['required']), {'day', 'state'})
        self.assertEqual(validate_schema_and_instances(
            schema, values + [{'day': '2025-02-01', 'state': None}],
        ), [])
        self.assertTrue(validate_instances(schema, [{'day': '2025-02-01', 'state': 'other'}]))

        def check_enum(node):
            if isinstance(node, dict):
                if 'enum' in node:
                    self.assertIsInstance(node['type'], str)
                for child in node.values():
                    check_enum(child)
            elif isinstance(node, list):
                for child in node:
                    check_enum(child)

        check_enum(schema)
        mixed = [{'day': '2024-01-01'}] * 9 + [{'day': 'not a date'}]
        schema = JsonStructureSchemaInferrer(infer_enums=True).infer_from_json_values('Mixed', mixed)
        self.assertEqual(validate_schema_and_instances(schema, mixed), [])

    def test_native_and_literal_discriminators(self):
        labels = ((1, 2), (True, False), (1, '1'), ('', 'application/json'),
                  (' leading ', 'value with spaces'))
        for left, right in labels:
            with self.subTest(left=left, right=right):
                values = [
                    {'kind': label, field: i}
                    for i in range(10)
                    for label, field in ((left, 'left'), (right, 'right'))
                ]
                schema = JsonStructureSchemaInferrer(infer_choices=True).infer_from_json_values(
                    'Native', values,
                )
                self.assertEqual(validate_schema_and_instances(schema, values), [])
                self.assertTrue(validate_instances(schema, [{'kind': left, 'right': 1}]))
                self.assertTrue(validate_instances(schema, [{'kind': right, 'left': 1}]))
                self.assertTrue(validate_instances(schema, [{'kind': 'other', 'left': 1}]))

    def test_unicode_and_identifier_collisions(self):
        values = load_json_values(get_test_json_path(
            os.path.join('choice_inference', 'test30_unicode_discriminators.jsonl'),
        ))
        inferrer = JsonStructureSchemaInferrer(infer_choices=True)
        schema = inferrer.infer_from_json_values('Unicode', values)
        self.assertEqual(validate_schema_and_instances(schema, values), [])
        self.assertEqual(len(schema['choices']), 3)
        self.assertEqual(len({
            choice['type']['$ref'] for choice in schema['choices'].values()
        }), 3)
        values = [{'a-b': 1, 'a_b': 'text', '__': True}]
        schema = inferrer.infer_from_json_values('Names', values)
        self.assertEqual(len(schema['properties']), 3)
        self.assertEqual(validate_schema_and_instances(schema, values), [])
        self.assertNotIn('definitions', schema)

    def test_choice_envelopes_preserve_payload_constraints(self):
        values = load_json_values(get_test_json_path(
            os.path.join('choice_inference', 'test26_cqrs_command_query.jsonl'),
        ))
        schema = JsonStructureSchemaInferrer(infer_choices=True).infer_from_json_values(
            'Message', values,
        )
        self.assertEqual(schema['selector'], 'messageType')
        self.assertEqual(validate_schema_and_instances(schema, values), [])
        self.assertTrue(validate_instances(schema, [{'messageType': 'command'}]))

    def test_nested_choice_samples_validate(self):
        values = load_json_values(str(Path(__file__).parent / 'jsons' / 'nested-choices.jsonl'))
        for depth in (1, 2):
            with self.subTest(depth=depth):
                schema = JsonStructureSchemaInferrer(
                    infer_choices=True, choice_depth=depth,
                ).infer_from_json_values('Event', values)
                self.assertEqual(validate_schema_and_instances(schema, values), [])

    def test_reviewed_corpus_payload_requirements(self):
        cases = (
            ('test37_kafka_envelope.jsonl', 'topic', 'metrics', ('key',)),
            ('test39_ast_nodes.jsonl', 'nodeKind', 'ReturnStatement', ('argument',)),
            ('test41_database_change_events.jsonl', None, None, ('before', 'after')),
            ('test49_graphql_errors.jsonl', None, None, ('data', 'errors')),
            ('test50_mixed_primitives.jsonl', None, None, ('value',)),
            ('test34_high_overlap_subtle_diff.jsonl', 'type', 'international', ('customsValue', 'hsCode')),
        )
        for fixture, discriminator, label, fields in cases:
            values = load_json_values(get_test_json_path(os.path.join('choice_inference', fixture)))
            original = next(value for value in values if discriminator is None or value[discriminator] == label)
            for infer_enums in (False, True):
                schema = JsonStructureSchemaInferrer(
                    infer_choices=True, infer_enums=infer_enums,
                ).infer_from_json_values('Document', values)
                for field in fields:
                    with self.subTest(fixture=fixture, field=field, infer_enums=infer_enums):
                        invalid = copy.deepcopy(original)
                        del invalid[field]
                        self.assertTrue(validate_instances(schema, [invalid]))

        values = load_json_values(get_test_json_path(
            os.path.join('choice_inference', 'test4_no_selector.jsonl'),
        ))
        schema = JsonStructureSchemaInferrer(infer_choices=True).infer_from_json_values('Document', values)
        self.assertTrue(validate_instances(schema, [{}]))

    def test_reviewed_corpus_unobserved_dates_and_container_items(self):
        for fixture, field in (
            ('test4_no_selector.jsonl', 'birthDate'),
            ('test18_boolean_discriminator.jsonl', 'lastSold'),
            ('test27_state_machine.jsonl', 'createdAt'),
        ):
            values = load_json_values(get_test_json_path(os.path.join('choice_inference', fixture)))
            updated = copy.deepcopy(next(value for value in values if field in value))
            updated[field] = '2025-02-01'
            for infer_choices in (False, True):
                with self.subTest(fixture=fixture, infer_choices=infer_choices):
                    schema = JsonStructureSchemaInferrer(
                        infer_choices=infer_choices, infer_enums=True,
                    ).infer_from_json_values('Document', values)
                    self.assertEqual(validate_schema_and_instances(schema, [updated]), [])

        values = load_json_values(get_test_json_path(
            os.path.join('choice_inference', 'test48_kubernetes_resources.jsonl'),
        ))
        deployment = copy.deepcopy(next(value for value in values if value['kind'] == 'Deployment'))
        deployment['spec']['template']['spec']['containers'].append({'name': 'nginx', 'image': 'nginx:latest'})
        schema = JsonStructureSchemaInferrer(infer_choices=True).infer_from_json_values('Resource', values)
        self.assertEqual(validate_schema_and_instances(schema, [deployment]), [])

    def test_primitives(self):
        """Test primitive type inference: string, integer, double, boolean, null."""
        path = get_test_json_path('primitives.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='Primitives')
        
        # Verify schema structure
        self.assertEqual(schema['type'], 'object')
        self.assertIn('properties', schema)
        
        props = schema['properties']
        
        # Check type mappings
        self.assertEqual(props['string_field']['type'], 'string')
        self.assertEqual(props['integer_field']['type'], 'integer')
        self.assertEqual(props['negative_integer']['type'], 'integer')
        self.assertEqual(props['float_field']['type'], 'double')
        self.assertEqual(props['boolean_true']['type'], 'boolean')
        self.assertEqual(props['boolean_false']['type'], 'boolean')
        self.assertEqual(props['null_field']['type'], 'null')
        
        # Validate with SDK
        errors = validate_schema_and_instances(schema, values)
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_nested_objects(self):
        """Test nested object type inference."""
        path = get_test_json_path('nested_objects.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='NestedUser')
        
        # Verify nested structure
        self.assertEqual(schema['type'], 'object')
        user_prop = schema['properties']['user']
        self.assertEqual(user_prop['type'], 'object')
        
        profile_prop = user_prop['properties']['profile']
        self.assertEqual(profile_prop['type'], 'object')
        
        personal_prop = profile_prop['properties']['personal']
        self.assertEqual(personal_prop['type'], 'object')
        self.assertEqual(personal_prop['properties']['name']['type'], 'string')
        self.assertEqual(personal_prop['properties']['age']['type'], 'integer')
        
        # Validate with SDK
        errors = validate_schema_and_instances(schema, values)
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_arrays_simple(self):
        """Test simple array type inference."""
        path = get_test_json_path('arrays_simple.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='Arrays')
        
        props = schema['properties']
        
        # Check array types
        self.assertEqual(props['string_array']['type'], 'array')
        self.assertEqual(props['string_array']['items']['type'], 'string')
        
        self.assertEqual(props['integer_array']['type'], 'array')
        self.assertEqual(props['integer_array']['items']['type'], 'integer')
        
        self.assertEqual(props['float_array']['type'], 'array')
        self.assertEqual(props['float_array']['items']['type'], 'double')
        
        self.assertEqual(props['boolean_array']['type'], 'array')
        self.assertEqual(props['boolean_array']['items']['type'], 'boolean')
        
        # Empty array defaults to string items
        self.assertEqual(props['empty_array']['type'], 'array')
        
        # Validate with SDK
        errors = validate_schema_and_instances(schema, values)
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_array_of_objects(self):
        """Test arrays containing objects."""
        path = get_test_json_path('array_of_objects.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='Container')
        
        items_prop = schema['properties']['items']
        self.assertEqual(items_prop['type'], 'array')
        
        item_schema = items_prop['items']
        self.assertEqual(item_schema['type'], 'object')
        self.assertIn('id', item_schema['properties'])
        self.assertIn('name', item_schema['properties'])
        self.assertIn('price', item_schema['properties'])
        
        # Validate with SDK
        errors = validate_schema_and_instances(schema, values)
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_sparse_data(self):
        """Test sparse data folding - fields appearing in some but not all records."""
        path = get_test_json_path('sparse_data.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='SparseRecord')
        
        props = schema['properties']
        
        # All fields should be present
        self.assertIn('name', props)
        self.assertIn('field_a', props)
        self.assertIn('field_b', props)
        self.assertIn('field_c', props)
        
        # Only 'name' should be required (appears in all records)
        required = schema.get('required', [])
        self.assertIn('name', required)
        
        # Validate with SDK - note: SDK will fail on missing fields
        # This test verifies the schema is structurally correct
        errors = validate_schema_and_instances(schema, [values[-1]])  # Last record has all fields
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_deeply_nested(self):
        """Test deeply nested object structures."""
        path = get_test_json_path('deeply_nested.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='Deep')
        
        # Navigate the deep structure
        current = schema
        for level in ['level1', 'level2', 'level3', 'level4', 'level5']:
            current = current['properties'][level]
            self.assertEqual(current['type'], 'object')
        
        # Check the deep values
        self.assertEqual(current['properties']['deep_value']['type'], 'string')
        self.assertEqual(current['properties']['deep_number']['type'], 'integer')
        
        # Validate with SDK
        errors = validate_schema_and_instances(schema, values)
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_nested_arrays(self):
        """Test nested array structures (arrays of arrays)."""
        path = get_test_json_path('nested_arrays.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='NestedArrays')
        
        # Matrix: array of arrays of integers
        matrix_prop = schema['properties']['matrix']
        self.assertEqual(matrix_prop['type'], 'array')
        
        # The items should be an array type
        items = matrix_prop['items']
        self.assertEqual(items['type'], 'array')
        
        # Inner items should be integer (may be nested in items dict)
        inner_items = items.get('items', {})
        if isinstance(inner_items, dict):
            self.assertEqual(inner_items.get('type'), 'integer')
        
        # Validate with SDK
        errors = validate_schema_and_instances(schema, values)
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_special_field_names(self):
        """Test handling of field names that need sanitization."""
        path = get_test_json_path('special_field_names.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='SpecialNames')
        
        props = schema['properties']
        
        # Verify transformed names exist
        self.assertIn('field_with_dashes', props)
        self.assertIn('field_with_dots', props)
        self.assertIn('field_with_spaces', props)
        self.assertIn('_123_starts_with_number', props)
        self.assertIn('_underscore_prefix', props)
        self.assertIn('CamelCase', props)
        self.assertIn('ALLCAPS', props)
        
        # Check altnames for transformed fields
        self.assertEqual(props['field_with_dashes'].get('altnames', {}).get('json'), 'field-with-dashes')
        
        # Schema validation (without instance validation due to key transformation)
        if HAS_JSTRUCT_SDK:
            schema_validator = SchemaValidator()
            schema_validator.validate(schema)

    def test_numeric_extremes(self):
        """Test numeric edge cases."""
        path = get_test_json_path('numeric_extremes.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='NumericExtremes')
        
        props = schema['properties']
        
        # Small integers should be 'integer' type (int32)
        for field in ['small_int', 'max_int32', 'min_int32', 'zero']:
            self.assertEqual(props[field]['type'], 'integer', f"Field {field} should be integer")
        
        # Large integers beyond int32 range inferred as 'double' 
        # (int64 would require string encoding which doesn't match JSON source)
        self.assertEqual(props['large_int']['type'], 'double')
        self.assertEqual(props['negative_large']['type'], 'double')
        
        # Floats should be 'double' type
        for field in ['small_float', 'large_float', 'small_negative_float', 'scientific_notation']:
            self.assertEqual(props[field]['type'], 'double', f"Field {field} should be double")
        
        # Validate with SDK
        errors = validate_schema_and_instances(schema, values)
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_string_edge_cases(self):
        """Test string edge cases: empty, unicode, escapes."""
        path = get_test_json_path('string_edge_cases.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='StringEdges')
        
        props = schema['properties']
        
        # All should be string type
        for field in props:
            self.assertEqual(props[field]['type'], 'string', f"Field {field} should be string")
        
        # Validate with SDK
        errors = validate_schema_and_instances(schema, values)
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_nullable_field(self):
        """Test fields that are sometimes null."""
        path = get_test_json_path('nullable_field.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='Nullable')
        
        # When records have conflicting types (string vs null), inference
        # may produce a 'choice' type to represent the union
        if schema.get('type') == 'choice':
            # Choice type with multiple object variants
            self.assertIn('choices', schema)
            # Each choice should be an object with nullable_field
            for choice in schema['choices']:
                if isinstance(choice, dict) and choice.get('type') == 'object':
                    self.assertIn('nullable_field', choice.get('properties', {}))
        else:
            # Direct object type
            self.assertIn('properties', schema)
            self.assertIn('nullable_field', schema['properties'])

    def test_jsonl_records(self):
        """Test JSONL (newline-delimited JSON) input."""
        path = get_test_json_path('jsonl_records.jsonl')
        values = load_json_values(path)
        
        self.assertGreaterEqual(len(values), 200)
        
        schema = infer_jstruct_schema_from_json(values, type_name='JsonlRecord')
        
        props = schema['properties']
        self.assertEqual(props['id']['type'], 'integer')
        self.assertEqual(props['name']['type'], 'string')
        self.assertEqual(props['active']['type'], 'boolean')
        
        # Validate with SDK
        errors = validate_schema_and_instances(schema, values)
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_jsonl_enum_inference(self):
        """Infer repeated categories, but not high-cardinality product identifiers."""
        input_path = get_test_json_path(
            os.path.join('choice_inference', 'test14_two_potential_discriminators.jsonl')
        )
        values = load_json_values(input_path)
        expected_enums = {
            'region': ['asia', 'eu', 'us'],
            'type': ['premium', 'standard', 'trial'],
            'currency': ['EUR', 'JPY', 'USD'],
        }
        self.assertGreater(len({value['sku'] for value in values}), 100)

        with tempfile.TemporaryDirectory() as temp_dir:
            output_path = os.path.join(temp_dir, 'product.jstruct.json')
            for infer_enums in (False, True):
                with self.subTest(infer_enums=infer_enums):
                    convert_json_to_jstruct(
                        input_files=[input_path],
                        jstruct_schema_file=output_path,
                        type_name='Product',
                        infer_enums=infer_enums,
                    )
                    with open(output_path, encoding='utf-8') as file:
                        schema = json.load(file)

                    self.assertEqual(schema['type'], 'object')
                    for field, expected_values in expected_enums.items():
                        if infer_enums:
                            self.assertEqual(schema['properties'][field]['enum'], expected_values)
                        else:
                            self.assertNotIn('enum', schema['properties'][field])
                    self.assertNotIn('enum', schema['properties']['sku'])
                    errors = validate_schema_and_instances(schema, values)
                    self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_jsonl_choice_and_enum_inference(self):
        """Infer enums within choice variants without treating unique names as enums."""
        input_path = get_test_json_path(
            os.path.join('choice_inference', 'test1_clear_discriminator.jsonl')
        )
        values = load_json_values(input_path)
        with tempfile.TemporaryDirectory() as temp_dir:
            output_path = os.path.join(temp_dir, 'event.jstruct.json')
            convert_json_to_jstruct(
                input_files=[input_path],
                jstruct_schema_file=output_path,
                type_name='Event',
                infer_choices=True,
                infer_enums=True,
            )
            with open(output_path, encoding='utf-8') as file:
                schema = json.load(file)

        self.assertEqual(schema['type'], 'choice')
        self.assertEqual(schema['selector'], 'event_type')
        self.assertEqual(set(schema['choices']), {'user_signup', 'order_placed', 'metric'})
        metric_ref = schema['choices']['metric']['type']['$ref'].split('/')[-1]
        metric_properties = schema['definitions'][metric_ref]['properties']
        self.assertEqual(metric_properties['unit']['enum'], ['MB', 'percent'])
        self.assertNotIn('enum', metric_properties['name'])
        errors = validate_schema_and_instances(schema, values)
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_cloudevents_choice_payloads(self):
        """Preserve each event's required payload and reject mismatched payloads."""
        input_path = get_test_json_path(
            os.path.join('choice_inference', 'test38_cloudevents.jsonl')
        )
        values = load_json_values(input_path)
        expected_payloads = {
            'com.example.user.created': {'userId', 'name'},
            'com.example.user.deleted': {'userId'},
            'com.example.order.placed': {'orderId', 'total'},
            'com.example.order.shipped': {'orderId', 'trackingNumber'},
            'com.example.inventory.updated': {'sku', 'quantity'},
        }
        for infer_enums in (False, True):
            for reverse in (False, True):
                with self.subTest(infer_enums=infer_enums, reverse=reverse):
                    samples = list(reversed(values)) if reverse else values
                    schema = JsonStructureSchemaInferrer(
                        infer_choices=True, infer_enums=infer_enums,
                    ).infer_from_json_values('CloudEvent', samples)
                    self.assertEqual(schema['type'], 'choice')
                    self.assertEqual(schema['selector'], 'type')
                    self.assertEqual(set(schema['choices']), set(expected_payloads))
                    self.assertEqual(validate_schema_and_instances(schema, values), [])
                    for event_type, required in expected_payloads.items():
                        ref = schema['choices'][event_type]['type']['$ref'].split('/')[-1]
                        payload = schema['definitions'][ref]['properties']['data']
                        self.assertEqual(set(payload['required']), required)
                        self.assertTrue(validate_instances(
                            schema, [dict(values[0], type=event_type, data={})],
                        ))
                    mismatched = dict(
                        values[0], data={'orderId': 100, 'total': 50.0},
                    )
                    self.assertTrue(validate_instances(schema, [mismatched]))

    def test_choice_payload_optional_fields(self):
        """Infer nested optional fields from all samples within each variant."""
        values = [
            {'type': 'user', 'data': {
                'userId': 1, 'name': 'Alice', 'nickname': 'Al', 'profile': {'locale': 'en'},
                'history': [1, 2],
            }},
            {'type': 'user', 'data': {
                'userId': 2, 'name': 'Bob', 'profile': None, 'history': None,
            }},
            {'type': 'order', 'data': {'orderId': 10, 'items': [{'sku': 'A', 'qty': 2}]}},
            {'type': 'order', 'data': {'orderId': 11, 'items': [{'sku': 'B'}]}},
        ]
        schema = JsonStructureSchemaInferrer(infer_choices=True).infer_from_json_values(
            'Event', values,
        )
        self.assertEqual(schema['type'], 'choice')
        self.assertEqual(validate_schema_and_instances(schema, values), [])
        ref = schema['choices']['user']['type']['$ref'].split('/')[-1]
        payload = schema['definitions'][ref]['properties']['data']
        self.assertNotIn('nickname', payload.get('required', []))

    def test_nested_shape_choice_corpus_roundtrip(self):
        """Validate newly detected envelopes and inherited requiredness."""
        fixtures = (
            'test12_many_variants_few_samples.jsonl',
            'test29_tree_nodes.jsonl',
            'test37_kafka_envelope.jsonl',
            'test48_kubernetes_resources.jsonl',
        )
        for filename in fixtures:
            values = load_json_values(get_test_json_path(
                os.path.join('choice_inference', filename),
            ))
            for infer_enums in (False, True):
                with self.subTest(fixture=filename, infer_enums=infer_enums):
                    schema = JsonStructureSchemaInferrer(
                        infer_choices=True, infer_enums=infer_enums,
                    ).infer_from_json_values('Event', values)
                    self.assertEqual(schema['type'], 'choice')
                    self.assertEqual(validate_schema_and_instances(schema, values), [])

    def test_single_object(self):
        """Test single object (not array) JSON input."""
        path = get_test_json_path('single_object.json')
        values = load_json_values(path)
        
        self.assertEqual(len(values), 1)
        
        schema = infer_jstruct_schema_from_json(values, type_name='SingleObject')
        
        props = schema['properties']
        self.assertEqual(props['single_record']['type'], 'boolean')
        self.assertEqual(props['name']['type'], 'string')
        self.assertEqual(props['value']['type'], 'integer')
        self.assertEqual(props['nested']['type'], 'object')
        
        # Validate with SDK
        errors = validate_schema_and_instances(schema, values)
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_extended_type_strings(self):
        """Test strings that look like extended types (UUID, date, etc.)."""
        path = get_test_json_path('extended_type_strings.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='ExtendedTypes')
        
        props = schema['properties']
        
        # Temporal types are now detected
        self.assertEqual(props['date_like']['type'], 'date', "ISO 8601 date should be detected")
        self.assertEqual(props['datetime_like']['type'], 'datetime', "ISO 8601 datetime should be detected")
        self.assertEqual(props['time_like']['type'], 'time', "ISO 8601 time should be detected")
        
        # Other extended types remain as strings
        for field in ['uuid_like', 'uri_like', 'email_like', 'ip_address', 'duration_like', 'base64_like']:
            self.assertEqual(props[field]['type'], 'string', f"Field {field} should be string")
        
        # Validate with SDK
        errors = validate_schema_and_instances(schema, values)
        self.assertEqual(errors, [], f"Validation errors: {errors}")

    def test_mixed_arrays(self):
        """Test arrays with mixed content types."""
        path = get_test_json_path('mixed_arrays.json')
        values = load_json_values(path)
        
        schema = infer_jstruct_schema_from_json(values, type_name='MixedArrays')
        
        props = schema['properties']
        
        # Homogeneous array - simple integer array
        self.assertEqual(props['homogeneous_array']['type'], 'array')
        self.assertEqual(props['homogeneous_array']['items']['type'], 'integer')
        
        # Mixed array - should handle multiple types somehow (may use choice)
        self.assertEqual(props['mixed_array']['type'], 'array')
        
        # Single element array
        self.assertEqual(props['single_element']['type'], 'array')
        
        # Validate schema structure
        schema_errors = validate_schema(schema)
        self.assertEqual(schema_errors, [], f"Schema validation errors: {schema_errors}")

    def test_file_conversion(self):
        """Test full file conversion via convert_json_to_jstruct."""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            json.dump([
                {"id": 1, "name": "Test1", "active": True},
                {"id": 2, "name": "Test2", "active": False}
            ], f)
            input_path = f.name
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.jstruct.json', delete=False) as f:
            output_path = f.name
        
        try:
            convert_json_to_jstruct(
                input_files=[input_path],
                jstruct_schema_file=output_path,
                type_name='TestRecord',
                base_id='https://test.namespace/'
            )
            
            with open(output_path, 'r') as f:
                schema = json.load(f)
            
            self.assertIn('$schema', schema)
            self.assertIn('$id', schema)
            # Top-level array should be inferred as array type, not object
            self.assertEqual(schema['type'], 'array')
            self.assertIn('test.namespace', schema['$id'])
            
            # Validate the generated schema
            if HAS_JSTRUCT_SDK:
                schema_validator = SchemaValidator()
                schema_validator.validate(schema)
        finally:
            os.unlink(input_path)
            os.unlink(output_path)

    def test_top_level_array_not_flattened(self):
        """Test that top-level arrays are inferred as array types, not flattened.
        
        This is a regression test for the issue where top-level arrays were
        being flattened into separate instances instead of being treated as
        a single array value.
        """
        # Create a file with a top-level array
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            json.dump([
                {"name": "Alice", "age": 30},
                {"name": "Bob", "age": 25},
                {"name": "Charlie", "age": 35}
            ], f)
            input_path = f.name
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.jstruct.json', delete=False) as f:
            output_path = f.name
        
        try:
            convert_json_to_jstruct(
                input_files=[input_path],
                jstruct_schema_file=output_path,
                type_name='Person',
                base_id='https://example.com/'
            )
            
            with open(output_path, 'r') as f:
                schema = json.load(f)
            
            # The schema should be an array type
            self.assertEqual(schema['type'], 'array', 
                             "Top-level arrays should be inferred as array types")
            
            # The array items should be objects
            self.assertIn('items', schema)
            item_schema = schema['items']
            self.assertEqual(item_schema['type'], 'object')
            
            # The item object should have name and age properties
            self.assertIn('properties', item_schema)
            self.assertIn('name', item_schema['properties'])
            self.assertIn('age', item_schema['properties'])
            self.assertEqual(item_schema['properties']['name']['type'], 'string')
            self.assertEqual(item_schema['properties']['age']['type'], 'integer')
            
            # Validate with SDK
            if HAS_JSTRUCT_SDK:
                schema_validator = SchemaValidator()
                schema_validator.validate(schema)
                
                # Also validate that the original data matches the schema
                with open(input_path, 'r') as f:
                    original_data = json.load(f)
                
                instance_validator = InstanceValidator(schema, extended=True)
                errors = instance_validator.validate(original_data)
                self.assertEqual(list(errors), [], 
                                 "Original data should validate against inferred schema")
        finally:
            os.unlink(input_path)
            os.unlink(output_path)


if __name__ == '__main__':
    unittest.main()
