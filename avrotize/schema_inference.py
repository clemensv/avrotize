"""Shared schema inference logic for JSON and XML data.

This module provides the core inference logic used by:
- json2a/json2s: Infer schema from JSON files
- xml2a/xml2s: Infer schema from XML files
- sql2a: Infer schema for JSON/XML columns in databases
"""

import copy
import json
import re
import xml.etree.ElementTree as ET
from typing import Any, Dict, List, Tuple, Callable

from avrotize.common import avro_name, get_tree_hash, unique_name

JsonNode = Dict[str, 'JsonNode'] | List['JsonNode'] | str | bool | int | float | None


class SchemaInferrer:
    """Base class for schema inference from JSON and XML data."""

    def __init__(self, namespace: str = '', type_name_prefix: str = '', altnames_key: str = 'json'):
        """Initialize the schema inferrer.

        Args:
            namespace: Namespace for generated types (Avro) or $id base (JSON Structure)
            type_name_prefix: Prefix for generated type names
            altnames_key: Key to use for altnames mapping (e.g., 'json', 'sql', 'xml')
        """
        self.namespace = namespace
        self.type_name_prefix = type_name_prefix
        self.altnames_key = altnames_key
        self.generated_types: List[str] = []

    def fold_record_types(self, base_record: dict, new_record: dict) -> Tuple[bool, dict]:
        """Merges two record types by combining their fields.

        When two records have overlapping fields with compatible types, they
        are folded into a single record with all fields. Fields that don't
        appear in all records become optional (nullable with null default).

        Args:
            base_record: The base record to merge into
            new_record: The new record to merge

        Returns:
            Tuple of (success, merged_record). If folding fails due to
            incompatible types, returns (False, new_record).
        """
        base_fields = copy.deepcopy(base_record).get("fields", [])
        new_fields = new_record.get("fields", [])
        
        # Track field names present in each record
        base_field_names = {f["name"] for f in base_fields}
        new_field_names = {f["name"] for f in new_fields}

        # Process fields from the new record
        for field in new_fields:
            base_field = next(
                (f for f in base_fields if f["name"] == field["name"]), None)
            if not base_field:
                # Field only in new record - add it as nullable
                new_field = copy.deepcopy(field)
                new_field["type"] = self._make_nullable(new_field["type"])
                new_field["default"] = None
                base_fields.append(new_field)
            else:
                # Field in both records - merge types
                merged_type = self._merge_field_types(base_field["type"], field["type"])
                if merged_type is None:
                    return False, new_record
                base_field["type"] = merged_type
        
        # Make fields that are only in base record nullable
        for base_field in base_fields:
            if base_field["name"] not in new_field_names and base_field["name"] in base_field_names:
                if not self._is_nullable(base_field["type"]):
                    base_field["type"] = self._make_nullable(base_field["type"])
                    base_field["default"] = None

        base_record["fields"] = base_fields
        return True, base_record

    def _is_nullable(self, avro_type: JsonNode) -> bool:
        """Check if an Avro type is nullable (contains null in union)."""
        if avro_type == "null":
            return True
        if isinstance(avro_type, list):
            return "null" in avro_type
        return False

    def _make_nullable(self, avro_type: JsonNode) -> JsonNode:
        """Make an Avro type nullable by wrapping in union with null."""
        if self._is_nullable(avro_type):
            return avro_type
        if avro_type == "null":
            return "null"
        if isinstance(avro_type, list):
            # Already a union, add null if not present
            if "null" not in avro_type:
                return ["null"] + list(avro_type)
            return avro_type
        # Wrap in union with null first (for Avro default null)
        return ["null", avro_type]

    def _merge_field_types(self, type1: JsonNode, type2: JsonNode) -> JsonNode | None:
        """Merge two Avro types into a compatible type.
        
        Returns the merged type, or None if types are incompatible.
        """
        # If types are identical, return as-is
        if type1 == type2:
            return type1
        
        # Handle null combinations - create nullable type
        if type1 == "null":
            return self._make_nullable(type2)
        if type2 == "null":
            return self._make_nullable(type1)
        
        # If one is already nullable and other is compatible base type
        if isinstance(type1, list) and "null" in type1:
            non_null_types = [t for t in type1 if t != "null"]
            if len(non_null_types) == 1 and non_null_types[0] == type2:
                return type1
            # Check if type2 is compatible with any non-null type
            for t in non_null_types:
                if t == type2:
                    return type1
                if isinstance(t, dict) and isinstance(type2, dict):
                    if t.get("type") == type2.get("type") == "record":
                        success, merged = self.fold_record_types(t, type2)
                        if success:
                            return ["null", merged]
            # Add type2 to the union
            return type1 + [type2] if type2 not in type1 else type1
        
        if isinstance(type2, list) and "null" in type2:
            non_null_types = [t for t in type2 if t != "null"]
            if len(non_null_types) == 1 and non_null_types[0] == type1:
                return type2
            # Add type1 to the union
            return type2 + [type1] if type1 not in type2 else type2
        
        # Both are primitives but different - try to create union
        if isinstance(type1, str) and isinstance(type2, str):
            # Create a nullable union with both types
            return ["null", type1, type2]
        
        # Both are records - try to fold
        if isinstance(type1, dict) and isinstance(type2, dict):
            if type1.get("type") == type2.get("type") == "record":
                success, merged = self.fold_record_types(type1, type2)
                if success:
                    return merged
            elif type1.get("type") == type2.get("type") == "array":
                # Merge array item types
                items1 = type1.get("items", "string")
                items2 = type2.get("items", "string")
                merged_items = self._merge_field_types(items1, items2)
                if merged_items is not None:
                    return {"type": "array", "items": merged_items}
        
        return None

    def consolidated_type_list(self, type_name: str, python_values: list, 
                                type_converter: Callable[[str, Any], JsonNode]) -> List[JsonNode]:
        """Consolidates a list of values into unique types.

        Eliminates duplicate types using tree hashing and attempts to fold
        compatible record types together.

        Args:
            type_name: Base name for generated types
            python_values: List of Python values to analyze
            type_converter: Function to convert Python values to schema types

        Returns:
            List of unique schema types
        """
        list_types = [type_converter(type_name, item) for item in python_values]

        # Eliminate duplicates using tree hashing
        tree_hashes = {}
        for item in list_types:
            tree_hash = get_tree_hash(item)
            if tree_hash.hash_value not in tree_hashes:
                tree_hashes[tree_hash.hash_value] = item
        list_types = list(tree_hashes.values())

        # Try to fold record types together
        unique_types = []
        prior_record = None
        for item in list_types:
            if isinstance(item, dict) and item.get("type") == "record":
                if prior_record is None:
                    prior_record = item
                else:
                    folded, record = self.fold_record_types(prior_record, item)
                    if not folded:
                        unique_types.append(item)
                    else:
                        prior_record = record
            else:
                unique_types.append(item)
        if prior_record is not None:
            unique_types.append(prior_record)

        # Consolidate array and map types
        array_types = [item["items"] for item in unique_types 
                       if isinstance(item, dict) and item.get("type") == "array"]
        map_types = [item["values"] for item in unique_types 
                     if isinstance(item, dict) and item.get("type") == "map"]
        list_types = [item for item in unique_types 
                      if not isinstance(item, dict) or item.get("type") not in ["array", "map"]]

        item_types: List[JsonNode] = []
        for item2 in array_types:
            if isinstance(item2, list):
                item_types.extend(item2)
            else:
                item_types.append(item2)
        if len(item_types) > 0:
            list_types.append({"type": "array", "items": item_types})

        value_types: List[JsonNode] = []
        for item3 in map_types:
            if isinstance(item3, list):
                value_types.extend(item3)
            else:
                value_types.append(item3)
        if len(value_types) > 0:
            list_types.append({"type": "map", "values": value_types})

        return list_types


class AvroSchemaInferrer(SchemaInferrer):
    """Infers Avro schemas from JSON and XML data."""

    def __init__(self, namespace: str = '', type_name_prefix: str = '', altnames_key: str = 'json',
                 infer_choices: bool = False, choice_depth: int = 1):
        """Initialize the Avro schema inferrer.

        Args:
            namespace: Namespace for generated types
            type_name_prefix: Prefix for generated type names
            altnames_key: Key to use for altnames mapping
            infer_choices: Whether to detect discriminated unions (choice types)
            choice_depth: Maximum nesting depth for recursive choice inference (1 = root only)
        """
        super().__init__(namespace, type_name_prefix, altnames_key)
        self.infer_choices = infer_choices
        self.choice_depth = choice_depth
        self.current_depth = 0  # Track current recursion depth

    def python_type_to_avro_type(self, type_name: str, python_value: Any) -> JsonNode:
        """Maps Python types to Avro types.

        Args:
            type_name: Name for the type being generated
            python_value: Python value to convert

        Returns:
            Avro schema type
        """
        simple_types = {
            int: "long",  # Use long for safety with large integers
            float: "double",
            str: "string",
            bool: "boolean",
            bytes: "bytes"
        }

        if python_value is None:
            return "null"

        if isinstance(python_value, dict):
            type_name_name = avro_name(type_name.rsplit('.', 1)[-1])
            type_name_namespace = (type_name.rsplit('.', 1)[0]) + "Types" if '.' in type_name else ''
            if self.namespace:
                type_namespace = self.namespace + ('.' if type_name_namespace else '') + type_name_namespace
            else:
                type_namespace = type_name_namespace
            record: Dict[str, JsonNode] = {
                "type": "record",
                "name": type_name_name,
            }
            if type_namespace:
                record["namespace"] = type_namespace
            fields: List[JsonNode] = []
            for key, value in python_value.items():
                original_key = key
                key = avro_name(key)
                field: Dict[str, JsonNode] = {
                    "name": key,
                    "type": self.python_type_to_avro_type(f"{type_name}.{key}", value)
                }
                if original_key != key:
                    field["altnames"] = {self.altnames_key: original_key}
                fields.append(field)
            record["fields"] = fields
            return record

        if isinstance(python_value, list):
            if len(python_value) > 0:
                item_types = self.consolidated_type_list(
                    type_name, python_value, self.python_type_to_avro_type)
            else:
                item_types = ["string"]
            if len(item_types) == 1:
                return {"type": "array", "items": item_types[0]}
            else:
                return {"type": "array", "items": item_types}

        return simple_types.get(type(python_value), "string")

    def infer_from_json_values(self, type_name: str, values: List[Any]) -> JsonNode:
        """Infers Avro schema from a list of JSON values.

        Args:
            type_name: Name for the root type
            values: List of parsed JSON values

        Returns:
            Inferred Avro schema
        """
        if not values:
            return "string"

        # Check for discriminated unions if enabled
        if self.infer_choices:
            choice_result = self._infer_choice_type(type_name, values)
            if choice_result is not None:
                return choice_result

        unique_types = self.consolidated_type_list(
            type_name, values, self.python_type_to_avro_type)

        if len(unique_types) > 1:
            # Try to merge all types into a single compatible type
            merged = unique_types[0]
            for t in unique_types[1:]:
                merged = self._merge_field_types(merged, t)
                if merged is None:
                    # Can't merge - return as union
                    return unique_types
            return merged
        elif len(unique_types) == 1:
            return unique_types[0]
        else:
            return "string"

    def _infer_choice_type(self, type_name: str, values: List[Any]) -> JsonNode | None:
        """Detect and generate schema for discriminated unions.
        
        Returns an Avro union schema if a discriminated union is detected,
        or None to fall back to standard inference.
        """
        from avrotize.choice_inference import NativeDiscriminatorValue, infer_choice_type
        from avrotize.common import avro_name
        
        result = infer_choice_type(values)
        
        if not result.is_choice:
            return None
        
        # Handle nested discriminator (envelope pattern)
        if result.nested_discriminator:
            nested = result.nested_discriminator
            parent_field = nested.field_path.split('.')[0]
            
            # Build the envelope type with the nested union
            envelope_cluster = result.clusters[0] if result.clusters else None
            if not envelope_cluster:
                return None
            
            # Get representative document
            rep_doc = envelope_cluster.documents[0].data if envelope_cluster.documents else {}
            
            # Build variant types from nested clusters
            variant_types = []
            used_variant_names: set[str] = set()
            for value in sorted(nested.values, key=lambda value: (type(value).__name__, str(value))):
                # Find cluster for this value
                cluster_docs = [c for c in nested.nested_clusters 
                               if any(d.field_values.get(nested.discriminator_field) == value 
                                     for d in c.documents)]
                if not cluster_docs:
                    continue
                cluster = cluster_docs[0]
                
                # Build variant record - preserve original casing
                variant_name = unique_name(avro_name(str(value)), used_variant_names)
                variant_namespace = self.namespace + '.' + avro_name(type_name) + 'Types' if self.namespace else avro_name(type_name) + 'Types'
                
                # Get fields from cluster's representative document
                variant_doc = cluster.documents[0].data if cluster.documents else {}
                variant_fields = []
                
                # Add discriminator field with default value
                native_value = value.value if isinstance(value, NativeDiscriminatorValue) else value
                variant_fields.append({
                    "name": avro_name(nested.discriminator_field),
                    "type": self.python_type_to_avro_type(nested.discriminator_field, native_value),
                    "default": native_value
                })
                
                # Add other fields
                for field_name in sorted(cluster.merged_signature):
                    if field_name == nested.discriminator_field:
                        continue
                    safe_name = avro_name(field_name)
                    # Find first non-null value from cluster documents for type inference
                    field_value = None
                    for doc in cluster.documents:
                        val = doc.data.get(field_name)
                        if val is not None:
                            field_value = val
                            break
                    if field_value is None:
                        field_value = variant_doc.get(field_name)
                    field_type = self.python_type_to_avro_type(f"{type_name}.{parent_field}.{safe_name}", field_value)
                    
                    is_required = field_name in cluster.required_fields
                    if not is_required:
                        field_type = self._make_nullable(field_type)
                    
                    field_def: Dict[str, JsonNode] = {"name": safe_name, "type": field_type}
                    if not is_required:
                        field_def["default"] = None
                    if field_name != safe_name:
                        field_def["altnames"] = {self.altnames_key: field_name}
                    variant_fields.append(field_def)
                
                variant_record: Dict[str, JsonNode] = {
                    "type": "record",
                    "name": variant_name,
                    "namespace": variant_namespace,
                    "fields": variant_fields
                }
                variant_types.append(variant_record)
            
            # Build envelope record
            envelope_fields = []
            for field_name in sorted(envelope_cluster.merged_signature):
                safe_name = avro_name(field_name)
                
                if field_name == parent_field:
                    # This is the union field
                    envelope_fields.append({
                        "name": safe_name,
                        "type": variant_types if len(variant_types) > 1 else variant_types[0]
                    })
                else:
                    field_value = rep_doc.get(field_name)
                    field_type = self.python_type_to_avro_type(f"{type_name}.{safe_name}", field_value)
                    
                    is_required = field_name in envelope_cluster.required_fields
                    if not is_required:
                        field_type = self._make_nullable(field_type)
                    
                    field_def = {"name": safe_name, "type": field_type}
                    if not is_required:
                        field_def["default"] = None
                    if field_name != safe_name:
                        field_def["altnames"] = {self.altnames_key: field_name}
                    envelope_fields.append(field_def)
            
            envelope_namespace = self.namespace if self.namespace else ''
            envelope_record: Dict[str, JsonNode] = {
                "type": "record",
                "name": avro_name(type_name),
                "fields": envelope_fields
            }
            if envelope_namespace:
                envelope_record["namespace"] = envelope_namespace
            
            return envelope_record
        
        # Handle top-level discriminated union
        if result.discriminator_field:
            variant_types = []
            
            used_variant_names = set()
            for value in sorted(result.discriminator_values, key=lambda value: (type(value).__name__, str(value))):
                # Find cluster for this value
                cluster_docs = [c for c in result.clusters 
                               if any(d.field_values.get(result.discriminator_field) == value 
                                     for d in c.documents)]
                if not cluster_docs:
                    continue
                cluster = cluster_docs[0]
                
                # Build variant record - preserve original casing
                variant_name = unique_name(avro_name(str(value)), used_variant_names)
                variant_namespace = self.namespace + '.' + avro_name(type_name) + 'Types' if self.namespace else avro_name(type_name) + 'Types'
                
                variant_doc = cluster.documents[0].data if cluster.documents else {}
                variant_fields = []
                
                # Add discriminator field with default value first
                disc_safe = avro_name(result.discriminator_field)
                native_value = value.value if isinstance(value, NativeDiscriminatorValue) else value
                variant_fields.append({
                    "name": disc_safe,
                    "type": self.python_type_to_avro_type(result.discriminator_field, native_value),
                    "default": native_value
                })
                
                # Add other fields
                for field_name in sorted(cluster.merged_signature):
                    if field_name == result.discriminator_field:
                        continue
                    safe_name = avro_name(field_name)
                    field_values = [
                        doc.data[field_name] for doc in cluster.documents
                        if field_name in doc.data
                    ]
                    field_types = self.consolidated_type_list(
                        f"{type_name}.{variant_name}.{safe_name}",
                        field_values, self.python_type_to_avro_type)
                    field_type = field_types[0] if len(field_types) == 1 else field_types
                    
                    is_required = field_name in cluster.required_fields
                    if not is_required:
                        field_type = self._make_nullable(field_type)
                    
                    field_def: Dict[str, JsonNode] = {"name": safe_name, "type": field_type}
                    if not is_required:
                        field_def["default"] = None
                    if field_name != safe_name:
                        field_def["altnames"] = {self.altnames_key: field_name}
                    variant_fields.append(field_def)
                
                variant_record: Dict[str, JsonNode] = {
                    "type": "record",
                    "name": variant_name,
                    "namespace": variant_namespace,
                    "fields": variant_fields
                }
                variant_types.append(variant_record)
            
            if len(variant_types) == 1:
                return variant_types[0]
            return variant_types
        
        # Undiscriminated union - fall back to standard inference
        return None

    def infer_from_xml_values(self, type_name: str, xml_strings: List[str]) -> JsonNode:
        """Infers Avro schema from a list of XML strings.

        Args:
            type_name: Name for the root type
            xml_strings: List of XML strings to analyze

        Returns:
            Inferred Avro schema
        """
        xml_structures: List[Dict[str, Any]] = []
        for xml_str in xml_strings:
            try:
                structure = self._parse_xml_to_dict(xml_str)
                if structure:
                    xml_structures.append(structure)
            except ET.ParseError:
                pass

        if not xml_structures:
            return "string"

        unique_types = self.consolidated_type_list(
            type_name, xml_structures, self.python_type_to_avro_type)

        if len(unique_types) > 1:
            # Try to merge all types into a single compatible type
            merged = unique_types[0]
            for t in unique_types[1:]:
                merged = self._merge_field_types(merged, t)
                if merged is None:
                    # Can't merge - return as union
                    return unique_types
            return merged
        elif len(unique_types) == 1:
            return unique_types[0]
        else:
            return "string"

    def _parse_xml_to_dict(self, xml_string: str) -> Dict[str, Any] | None:
        """Parses XML string to a dictionary structure for schema inference."""
        try:
            root = ET.fromstring(xml_string)
            return self._element_to_dict(root)
        except ET.ParseError:
            return None

    def _element_to_dict(self, element: ET.Element) -> Dict[str, Any]:
        """Converts an XML element to a dictionary."""
        result: Dict[str, Any] = {}

        # Handle attributes
        for attr_name, attr_value in element.attrib.items():
            # Strip namespace from attribute name
            attr_name = attr_name.split('}')[-1] if '}' in attr_name else attr_name
            result[f"@{attr_name}"] = attr_value

        # Handle text content
        if element.text and element.text.strip():
            if len(element) == 0 and not element.attrib:
                return element.text.strip()  # type: ignore
            result["#text"] = element.text.strip()

        # Handle child elements
        for child in element:
            child_tag = child.tag.split('}')[-1] if '}' in child.tag else child.tag
            child_dict = self._element_to_dict(child)

            if child_tag in result:
                # Convert to list if multiple children with same tag
                if not isinstance(result[child_tag], list):
                    result[child_tag] = [result[child_tag]]
                result[child_tag].append(child_dict)
            else:
                result[child_tag] = child_dict

        return result


class JsonStructureSchemaInferrer(SchemaInferrer):
    """Infers JSON Structure schemas from all observed JSON and XML values."""

    def __init__(self, namespace: str = '', type_name_prefix: str = '', base_id: str = '',
                 infer_choices: bool = False, choice_depth: int = 1, infer_enums: bool = False,
                 enum_max_values: int = 50, enum_max_ratio: float = 0.1):
        super().__init__(namespace, type_name_prefix)
        self.base_id = base_id or 'https://example.com/'
        self.definitions: Dict[str, Any] = {}
        self._definition_names: set[str] = set()
        self.infer_choices = infer_choices
        self.choice_depth = choice_depth
        self.infer_enums = infer_enums
        self.enum_max_values = enum_max_values
        self.enum_max_ratio = enum_max_ratio

    def _definition_name(self, hint: str) -> str:
        return unique_name(avro_name(hint), self._definition_names)

    def _define(self, hint: str, schema: Dict[str, Any]) -> Dict[str, str]:
        name = self._definition_name(hint)
        definition = copy.deepcopy(schema)
        if not isinstance(definition.get("type"), list):
            definition["name"] = name
        self.definitions[name] = definition
        return {"$ref": f"#/definitions/{name}"}

    def _union(self, type_name: str, schemas: List[Dict[str, Any]]) -> Dict[str, Any]:
        if len(schemas) == 1:
            return schemas[0]
        members: List[Any] = []
        for schema in schemas:
            if set(schema) == {"type"}:
                member = schema["type"]
                additions = member if isinstance(member, list) else [member]
            else:
                hint = schema.get("name", f"{type_name}_{schema['type']}")
                additions = [self._define(hint, schema)]
            for addition in additions:
                if addition not in members:
                    members.append(addition)
        return {"type": members}

    def _make_jstruct_nullable(self, type_schema: Dict[str, Any] | str) -> Dict[str, Any]:
        schema = {"type": type_schema} if isinstance(type_schema, str) else type_schema
        return self._union("Nullable", [schema, {"type": "null"}])

    def _infer_type_from_values(self, values: List[Any]) -> Dict[str, Any] | str | None:
        if values and all(isinstance(value, str) for value in values):
            string_types = {self._infer_string_type(value) for value in values}
            if len(string_types) == 1 and "string" not in string_types:
                return next(iter(string_types))
            if string_types == {"string"}:
                is_enum, enum_values = self._is_enum_candidate(values)
                if is_enum:
                    return {"type": "string", "enum": enum_values}
            return "string"
        if values and all(type(value) is int for value in values):
            if min(values) < -2147483648 or max(values) > 2147483647:
                # Large integer types are string-encoded; retain the numeric wire format.
                return "double"
            return "integer"
        return None

    def _infer_values(self, type_name: str, values: List[Any], depth: int = 0) -> Dict[str, Any]:
        if not values:
            return {"type": "any"}
        groups: Dict[str, List[Any]] = {}
        for value in values:
            if value is None:
                kind = "null"
            elif isinstance(value, bool):
                kind = "boolean"
            elif isinstance(value, (int, float)):
                kind = "number"
            elif isinstance(value, str):
                kind = "string"
            elif isinstance(value, dict):
                kind = "object"
            elif isinstance(value, list):
                kind = "array"
            elif isinstance(value, bytes):
                kind = "binary"
            else:
                raise TypeError(f"Unsupported value at {type_name}: {type(value).__name__}")
            groups.setdefault(kind, []).append(value)

        schemas = []
        for kind in ("boolean", "number", "string", "object", "array", "binary", "null"):
            samples = groups.get(kind)
            if samples is None:
                continue
            if kind == "object":
                schema = None
                if self.infer_choices and depth < self.choice_depth:
                    schema = self._infer_choice_type(type_name, samples, depth)
                if schema is None:
                    schema = self._infer_object_type_from_values(type_name, samples, depth)
            elif kind == "array":
                items = [item for sample in samples for item in sample]
                schema = {"type": "array", "items": self._infer_values(type_name, items, depth)}
            elif kind in ("number", "string"):
                inferred = self._infer_type_from_values(samples)
                schema = inferred if isinstance(inferred, dict) else {"type": inferred or "double"}
            else:
                schema = {"type": kind}
            schemas.append(schema)
        return self._union(type_name, schemas)

    def _property_names(self, objects: List[Dict[str, Any]]) -> Dict[str, str]:
        originals = sorted({key for obj in objects for key in obj})
        used = {name for name in originals if avro_name(name) == name}
        names = {name: name for name in used}
        for name in originals:
            if name not in names:
                names[name] = unique_name(avro_name(name), used)
        return names

    def _infer_object_type_from_values(
        self, type_name: str, obj_values: List[Dict], depth: int = 0,
        field_names: Dict[str, str] | None = None,
    ) -> Dict[str, Any]:
        names = field_names if field_names is not None else self._property_names(obj_values)
        field_values: Dict[str, List[Any]] = {}
        for obj in obj_values:
            for key, value in obj.items():
                field_values.setdefault(key, []).append(value)
        if not field_values:
            return {"type": "map", "name": avro_name(type_name), "values": {"type": "any"}}

        properties = {}
        required = []
        for original in sorted(field_values):
            canonical = names[original]
            samples = field_values[original]
            prop = self._infer_values(f"{type_name}.{canonical}", samples, depth)
            if original != canonical:
                prop["altnames"] = {self.altnames_key: original}
            properties[canonical] = prop
            if len(samples) == len(obj_values):
                required.append(canonical)
        schema: Dict[str, Any] = {
            "type": "object", "name": avro_name(type_name), "properties": properties,
        }
        if required:
            schema["required"] = required
        return schema

    def _infer_choice_type(
        self, type_name: str, values: List[Any], depth: int = 0,
    ) -> Dict[str, Any] | None:
        from avrotize.choice_inference import infer_choice_type

        result = infer_choice_type(values)
        if not result.is_choice or result.nested_discriminator:
            # Nested objects are inferred recursively at their own wire location.
            return None
        return self._build_choice_from_inference(type_name, result, values, depth)

    def _build_choice_from_inference(
        self, type_name: str, result: Any, values: List[Any], depth: int,
    ) -> Dict[str, Any] | None:
        discriminator = result.discriminator_field
        groups: List[Tuple[Any, List[Dict[str, Any]]]] = []
        if discriminator is not None:
            by_value: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
            for value in values:
                if discriminator not in value or type(value[discriminator]) not in (str, bool, int, float):
                    return None
                label = value[discriminator]
                identity = (type(label).__name__, json.dumps(label))
                by_value.setdefault(identity, []).append(value)
            groups = [(samples[0][discriminator], samples)
                      for _, samples in sorted(by_value.items())]
        elif all(values):
            clusters = sorted(result.clusters, key=lambda cluster: tuple(sorted(cluster.merged_signature)))
            groups = [(None, [doc.data for doc in cluster.documents]) for cluster in clusters]
        if len(groups) < 2:
            return None

        inline = discriminator is not None and all(isinstance(label, str) for label, _ in groups)
        names = self._property_names(values)
        base_name = self._definition_name(f"{type_name}Base") if inline else None
        variants = []
        for index, (label, samples) in enumerate(groups):
            hint = label if isinstance(label, str) else json.dumps(label)
            if discriminator is None:
                hint = f"{type_name}Variant{index + 1}"
            name = self._definition_name(hint)
            variant = self._infer_object_type_from_values(name, samples, depth + 1, names)
            if discriminator is not None and not inline:
                prop = variant["properties"][names[discriminator]]
                prop["enum"] = [label]
            variants.append((label, name, variant))

        if not inline:
            for _, name, variant in variants:
                self.definitions[name] = variant
            return {"type": [{"$ref": f"#/definitions/{name}"} for _, name, _ in variants]}

        disc_safe = names[discriminator]
        first = variants[0][2]
        common = set.intersection(*(set(variant["properties"]) for _, _, variant in variants))
        common.discard(disc_safe)
        common = {
            name for name in common
            if all(
                variant["properties"][name] == first["properties"][name]
                and (name in variant.get("required", [])) == (name in first.get("required", []))
                for _, _, variant in variants
            )
        }
        base_properties = {name: first["properties"][name] for name in sorted(common)}
        disc_schema = self._infer_type_from_values([value[discriminator] for value in values])
        base_properties[disc_safe] = disc_schema if isinstance(disc_schema, dict) else {"type": "string"}
        if discriminator != disc_safe:
            base_properties[disc_safe]["altnames"] = {self.altnames_key: discriminator}
        base: Dict[str, Any] = {
            "abstract": True, "type": "object", "name": base_name, "properties": base_properties,
        }
        base_required = sorted(common & set(first.get("required", [])))
        if base_required:
            base["required"] = base_required
        self.definitions[base_name] = base

        choices = {}
        for label, name, variant in variants:
            variant["$extends"] = f"#/definitions/{base_name}"
            variant["properties"] = {
                key: prop for key, prop in variant["properties"].items()
                if key not in common and key != disc_safe
            }
            required = [key for key in variant.get("required", []) if key not in common and key != disc_safe]
            variant.pop("required", None)
            if required:
                variant["required"] = required
            self.definitions[name] = variant
            choices[label] = {"type": {"$ref": f"#/definitions/{name}"}}
        return {
            "type": "choice", "name": avro_name(type_name),
            "$extends": f"#/definitions/{base_name}", "selector": disc_safe, "choices": choices,
        }

    def python_type_to_jstruct_type(self, type_name: str, python_value: Any) -> Dict[str, Any] | str:
        schema = self._infer_values(type_name, [python_value])
        return schema["type"] if set(schema) == {"type"} and isinstance(schema["type"], str) else schema

    def consolidated_jstruct_type_list(self, type_name: str, python_values: list) -> List[Any]:
        return [self._infer_values(type_name, python_values)] if python_values else []

    def infer_from_json_values(self, type_name: str, values: List[Any]) -> Dict[str, Any]:
        self.definitions = {}
        self._definition_names = {avro_name(type_name)}
        return self._wrap_schema(self._infer_values(type_name, values), type_name)

    def infer_from_xml_values(self, type_name: str, xml_strings: List[str]) -> Dict[str, Any]:
        structures = []
        for xml in xml_strings:
            structure = self._parse_xml_to_dict(xml)
            if structure is not None:
                structures.append(structure)
        return self.infer_from_json_values(type_name, structures)

    def _wrap_schema(self, schema: Dict[str, Any], type_name: str) -> Dict[str, Any]:
        name = avro_name(type_name)
        result = {
            "$schema": "https://json-structure.org/meta/core/v0/#",
            "$id": f"{self.base_id.rstrip('/')}/{name}",
            "name": name,
        }
        if isinstance(schema.get("type"), list):
            result["$root"] = self._define(f"{name}Value", schema)["$ref"]
        else:
            result.update(schema)
        if self.definitions:
            result["definitions"] = self.definitions
        return result

    PYTHON_TO_JSTRUCT_TYPES = {
        int: "integer",
        float: "double",
        str: "string",
        bool: "boolean",
        bytes: "binary"
    }

    _DATETIME_PATTERN = re.compile(r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?$')

    _DATE_PATTERN = re.compile(r'^\d{4}-\d{2}-\d{2}$')

    _TIME_PATTERN = re.compile(r'^\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?$')

    _ID_PATTERN = re.compile(r'^[A-Z]{2,5}-[A-Z]{2,5}-[A-Z0-9]+$')

    _NUMERIC_STRING_PATTERN = re.compile(r'^-?\d+\.?\d*$')

    def _infer_string_type(self, value: str) -> str:
        """Infer the specific type for a string value (datetime, date, time, or string).
        
        Args:
            value: String value to analyze
            
        Returns:
            Type string: 'datetime', 'date', 'time', or 'string'
        """
        if self._DATETIME_PATTERN.match(value):
            return 'datetime'
        if self._DATE_PATTERN.match(value):
            return 'date'
        if self._TIME_PATTERN.match(value):
            return 'time'
        return 'string'

    def _is_enum_candidate(self, values: List[Any]) -> tuple[bool, List[str]]:
        """Check if a list of values represents an enum type.
        
        Args:
            values: List of field values from documents
            
        Returns:
            Tuple of (is_enum, sorted_unique_values)
        """
        if not self.infer_enums:
            return False, []
        
        # Filter to non-null string values
        string_values = [v for v in values if isinstance(v, str)]
        if len(string_values) < 5:  # Need sufficient samples
            return False, []
        
        unique_values = set(string_values)
        num_unique = len(unique_values)
        num_samples = len(string_values)
        
        # Require at least 2 unique values - single-value enums are useless
        if num_unique < 2:
            return False, []
        
        # Check cardinality constraints
        if num_unique > self.enum_max_values:
            return False, []
        
        ratio = num_unique / num_samples
        if ratio > self.enum_max_ratio:
            return False, []
        
        # Check if values look like enum values (not IDs, timestamps, etc.)
        for val in unique_values:
            # Skip if looks like UUID (xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx)
            if len(val) == 36 and val.count('-') == 4:
                return False, []
            # Skip if looks like an ID pattern (e.g., DFL-MAT-J041T9, DFL-CLU-000003)
            if self._ID_PATTERN.match(val):
                return False, []
            # Skip if looks like ISO timestamp
            if self._DATETIME_PATTERN.match(val):
                return False, []
            # Skip if too long (probably not an enum)
            if len(val) > 50:
                return False, []
            # Skip if looks like a path or URL
            if '/' in val and len(val) > 20:
                return False, []
            # Skip if looks like a numeric value as string (coordinates, etc.)
            if self._NUMERIC_STRING_PATTERN.match(val):
                return False, []
        
        return True, sorted(unique_values)

    def fold_jstruct_record_types(self, base_record: dict, new_record: dict) -> Tuple[bool, dict]:
        """Merges two JSON Structure object types by combining their properties.

        Args:
            base_record: The base object to merge into
            new_record: The new object to merge

        Returns:
            Tuple of (success, merged_object)
        """
        base_props = copy.deepcopy(base_record).get("properties", {})
        new_props = new_record.get("properties", {})
        base_required = set(base_record.get("required", []))
        new_required = set(new_record.get("required", []))

        for prop_name, prop_schema in new_props.items():
            if prop_name not in base_props:
                base_props[prop_name] = prop_schema
                # Property only in some records is not required
            else:
                # Property exists in both - check compatibility
                base_type = base_props[prop_name].get("type") if isinstance(base_props[prop_name], dict) else base_props[prop_name]
                new_type = prop_schema.get("type") if isinstance(prop_schema, dict) else prop_schema

                if base_type != new_type:
                    # Types differ - can't fold simply
                    if base_type == "object" and new_type == "object":
                        # Try to fold nested objects
                        success, merged = self.fold_jstruct_record_types(
                            base_props[prop_name], prop_schema)
                        if success:
                            base_props[prop_name] = merged
                        else:
                            return False, new_record
                    else:
                        return False, new_record
                elif base_type == "array":
                    # Both are arrays - try to merge the item schemas
                    base_items = base_props[prop_name].get("items", {})
                    new_items = prop_schema.get("items", {})
                    if isinstance(base_items, dict) and isinstance(new_items, dict):
                        base_item_type = base_items.get("type")
                        new_item_type = new_items.get("type")
                        if base_item_type == "object" and new_item_type == "object":
                            # Merge object item schemas
                            success, merged_items = self.fold_jstruct_record_types(base_items, new_items)
                            if success:
                                base_props[prop_name] = copy.deepcopy(base_props[prop_name])
                                base_props[prop_name]["items"] = merged_items

        # Update required - only properties in ALL records are required
        merged_required = base_required & new_required

        base_record["properties"] = base_props
        if merged_required:
            base_record["required"] = list(merged_required)
        elif "required" in base_record:
            del base_record["required"]

        return True, base_record

    def _parse_xml_to_dict(self, xml_string: str) -> Dict[str, Any] | None:
        """Parses XML string to a dictionary structure for schema inference."""
        try:
            root = ET.fromstring(xml_string)
            return self._element_to_dict(root)
        except ET.ParseError:
            return None

    def _element_to_dict(self, element: ET.Element) -> Dict[str, Any]:
        """Converts an XML element to a dictionary."""
        result: Dict[str, Any] = {}

        # Handle attributes (prefix with @ for XML attributes)
        for attr_name, attr_value in element.attrib.items():
            attr_name = attr_name.split('}')[-1] if '}' in attr_name else attr_name
            result[f"@{attr_name}"] = attr_value

        # Handle text content
        if element.text and element.text.strip():
            if len(element) == 0 and not element.attrib:
                return element.text.strip()  # type: ignore
            result["#text"] = element.text.strip()

        # Handle child elements
        for child in element:
            child_tag = child.tag.split('}')[-1] if '}' in child.tag else child.tag
            child_dict = self._element_to_dict(child)

            if child_tag in result:
                if not isinstance(result[child_tag], list):
                    result[child_tag] = [result[child_tag]]
                result[child_tag].append(child_dict)
            else:
                result[child_tag] = child_dict

        return result


# Convenience functions for direct use

def infer_avro_schema_from_json(
    json_values: List[Any],
    type_name: str = 'Document',
    namespace: str = ''
) -> JsonNode:
    """Infers Avro schema from JSON values.

    Args:
        json_values: List of parsed JSON values
        type_name: Name for the root type
        namespace: Avro namespace

    Returns:
        Inferred Avro schema
    """
    inferrer = AvroSchemaInferrer(namespace=namespace)
    return inferrer.infer_from_json_values(type_name, json_values)


def infer_avro_schema_from_xml(
    xml_strings: List[str],
    type_name: str = 'Document',
    namespace: str = ''
) -> JsonNode:
    """Infers Avro schema from XML strings.

    Args:
        xml_strings: List of XML strings
        type_name: Name for the root type
        namespace: Avro namespace

    Returns:
        Inferred Avro schema
    """
    inferrer = AvroSchemaInferrer(namespace=namespace)
    return inferrer.infer_from_xml_values(type_name, xml_strings)


def infer_jstruct_schema_from_json(
    json_values: List[Any],
    type_name: str = 'Document',
    base_id: str = 'https://example.com/'
) -> Dict[str, Any]:
    """Infers JSON Structure schema from JSON values.

    Args:
        json_values: List of parsed JSON values
        type_name: Name for the root type
        base_id: Base URI for $id generation

    Returns:
        Complete JSON Structure schema
    """
    inferrer = JsonStructureSchemaInferrer(base_id=base_id)
    return inferrer.infer_from_json_values(type_name, json_values)


def infer_jstruct_schema_from_xml(
    xml_strings: List[str],
    type_name: str = 'Document',
    base_id: str = 'https://example.com/'
) -> Dict[str, Any]:
    """Infers JSON Structure schema from XML strings.

    Args:
        xml_strings: List of XML strings
        type_name: Name for the root type
        base_id: Base URI for $id generation

    Returns:
        Complete JSON Structure schema
    """
    inferrer = JsonStructureSchemaInferrer(base_id=base_id)
    return inferrer.infer_from_xml_values(type_name, xml_strings)
