"""A small JSON Schema checker (stdlib only) for the ``docs/*.schema.json`` files.

Supports the keywords those schemas use: ``type`` (name or list), ``enum``,
``const``, ``required``, ``properties``, ``additionalProperties: false``,
``items``, ``minItems``, ``minimum``, ``maximum``, ``minLength``, ``pattern``,
``oneOf`` and local ``$ref`` of the form ``#/definitions/name``. It is not a
general validator: an unknown keyword stops with an error instead of being
ignored, so a schema cannot silently stop checking something.
"""
from __future__ import annotations

import json
from pathlib import Path
import re
from typing import Any, Mapping


KNOWN = {
    "$schema", "$id", "title", "description", "definitions", "$ref", "type", "enum", "const",
    "required", "properties", "additionalProperties", "items", "minItems", "minimum", "maximum",
    "minLength", "pattern", "oneOf",
}
_TYPES = {
    "object": lambda v: isinstance(v, dict),
    "array": lambda v: isinstance(v, list),
    "string": lambda v: isinstance(v, str),
    "boolean": lambda v: isinstance(v, bool),
    "integer": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "number": lambda v: isinstance(v, (int, float)) and not isinstance(v, bool),
    "null": lambda v: v is None,
}


def load_schema(path: str | Path) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def validate(instance: Any, schema: Mapping[str, Any]) -> list[str]:
    """Return the list of violations (empty when the instance is valid)."""
    errors: list[str] = []
    _check(instance, schema, schema, "$", errors)
    return errors


def _resolve(ref: str, root: Mapping[str, Any]) -> Mapping[str, Any]:
    prefix = "#/definitions/"
    if not ref.startswith(prefix):
        raise ValueError(f"unsupported $ref {ref!r}")
    return root["definitions"][ref[len(prefix):]]


def _check(value: Any, schema: Mapping[str, Any], root: Mapping[str, Any], path: str,
           errors: list[str]) -> None:
    unknown = set(schema) - KNOWN
    if unknown:
        raise ValueError(f"unsupported schema keywords at {path}: {sorted(unknown)}")
    if "$ref" in schema:
        _check(value, _resolve(schema["$ref"], root), root, path, errors)
        return
    if "oneOf" in schema:
        matches = 0
        for option in schema["oneOf"]:
            trial: list[str] = []
            _check(value, option, root, path, trial)
            matches += not trial
        if matches != 1:
            errors.append(f"{path}: matches {matches} of the oneOf options, expected exactly 1")
        return
    if "type" in schema:
        names = schema["type"] if isinstance(schema["type"], list) else [schema["type"]]
        if not any(_TYPES[name](value) for name in names):
            errors.append(f"{path}: expected type {names}")
            return
    if "const" in schema and value != schema["const"]:
        errors.append(f"{path}: must equal {schema['const']!r}")
    if "enum" in schema and value not in schema["enum"]:
        errors.append(f"{path}: not one of {schema['enum']}")
    if isinstance(value, str):
        if "minLength" in schema and len(value) < schema["minLength"]:
            errors.append(f"{path}: shorter than {schema['minLength']}")
        if "pattern" in schema and re.search(schema["pattern"], value) is None:
            errors.append(f"{path}: does not match pattern")
    if _TYPES["number"](value):
        if "minimum" in schema and value < schema["minimum"]:
            errors.append(f"{path}: below {schema['minimum']}")
        if "maximum" in schema and value > schema["maximum"]:
            errors.append(f"{path}: above {schema['maximum']}")
    if isinstance(value, list):
        if "minItems" in schema and len(value) < schema["minItems"]:
            errors.append(f"{path}: fewer than {schema['minItems']} items")
        if "items" in schema:
            for index, item in enumerate(value):
                _check(item, schema["items"], root, f"{path}[{index}]", errors)
    if isinstance(value, dict):
        for name in schema.get("required", ()):
            if name not in value:
                errors.append(f"{path}: missing required {name!r}")
        properties = schema.get("properties", {})
        for name, item in value.items():
            if name in properties:
                _check(item, properties[name], root, f"{path}.{name}", errors)
            elif schema.get("additionalProperties") is False:
                errors.append(f"{path}: unexpected property {name!r}")
