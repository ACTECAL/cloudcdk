from __future__ import annotations

import importlib
import json
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

from .errors import DriverDependencyError, ValidationError
from .types import NoSqlItem, QueryCondition


def to_bytes(body: Union[str, bytes, bytearray]) -> bytes:
    if isinstance(body, bytes):
        return body
    if isinstance(body, bytearray):
        return bytes(body)
    if isinstance(body, str):
        return body.encode("utf-8")
    raise ValidationError(f"Unsupported body type: {type(body).__name__}")


def serialize_queue_body(body: Union[str, Dict[str, Any]]) -> str:
    if isinstance(body, str):
        return body
    return json.dumps(body)


def extract_item_key(
    key: Union[str, Dict[str, Any]], key_field: str = "id"
) -> Tuple[str, str, Dict[str, Any]]:
    if isinstance(key, str):
        return key_field, key, {key_field: key}
    if not key:
        raise ValidationError("Item key dict cannot be empty", operation="nosql.key")
    field = key_field if key_field in key else next(iter(key.keys()))
    raw_val = key.get(field)
    if raw_val is None:
        raise ValidationError(
            f'Item key field "{field}" cannot be None', operation="nosql.key"
        )
    return field, str(raw_val), dict(key)


def matches_conditions(
    item: NoSqlItem, where: Optional[List[QueryCondition]] = None
) -> bool:
    if not where:
        return True
    for cond in where:
        actual = item.get(cond.field)
        target = cond.value
        op = cond.op
        if op == "eq":
            if actual != target:
                return False
        elif op == "ne":
            if actual == target:
                return False
        elif op == "gt":
            if actual is None or not (actual > target):
                return False
        elif op == "gte":
            if actual is None or not (actual >= target):
                return False
        elif op == "lt":
            if actual is None or not (actual < target):
                return False
        elif op == "lte":
            if actual is None or not (actual <= target):
                return False
        elif op == "contains":
            if isinstance(actual, str) and isinstance(target, str):
                if target not in actual:
                    return False
            elif isinstance(actual, (list, tuple, set)):
                if target not in actual:
                    return False
            else:
                return False
        else:
            raise ValidationError(
                f"Unsupported query operator: {op}", operation="nosql.query"
            )
    return True


def load_optional_module(
    module_name: str, pip_package: str, provider: str, operation: str
) -> Any:
    try:
        return importlib.import_module(module_name)
    except ImportError as exc:
        raise DriverDependencyError(pip_package, provider, operation, cause=exc) from exc
