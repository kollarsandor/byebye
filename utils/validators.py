import json
from typing import Any


class JSONValidationError(ValueError):
    pass


def validate_json_size(data: Any, max_size_bytes: int = 1048576) -> Any:
    if data is None:
        return data
    
    try:
        serialized = json.dumps(data, default=str)
        size = len(serialized.encode('utf-8'))
        
        if size > max_size_bytes:
            raise JSONValidationError(
                f"JSON data exceeds maximum size of {max_size_bytes} bytes (got {size} bytes)"
            )
        
        return data
    except (TypeError, ValueError) as e:
        if isinstance(e, JSONValidationError):
            raise
        raise JSONValidationError(f"Invalid JSON data: {e}")


def validate_json_depth(data: Any, max_depth: int = 10, current_depth: int = 0) -> Any:
    if data is None:
        return data
    
    if current_depth > max_depth:
        raise JSONValidationError(
            f"JSON data exceeds maximum depth of {max_depth}"
        )
    
    if isinstance(data, dict):
        for value in data.values():
            validate_json_depth(value, max_depth, current_depth + 1)
    elif isinstance(data, list):
        for item in data:
            validate_json_depth(item, max_depth, current_depth + 1)
    
    return data


def validate_json_field(data: Any, max_size_bytes: int = 1048576, max_depth: int = 10) -> Any:
    if data is None:
        return data
    
    validate_json_size(data, max_size_bytes)
    validate_json_depth(data, max_depth)
    
    return data
