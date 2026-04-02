import json
import hashlib
import logging
from typing import Any, Dict, List, Optional
from enum import Enum

logger = logging.getLogger(__name__)


class ChangeType(str, Enum):
    ADDED = "added"
    REMOVED = "removed"
    CHANGED = "changed"
    UNCHANGED = "unchanged"


class DiffResult:
    def __init__(
        self,
        change_type: ChangeType,
        path: str,
        old_value: Any = None,
        new_value: Any = None
    ):
        self.change_type = change_type
        self.path = path
        self.old_value = old_value
        self.new_value = new_value
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "type": self.change_type.value,
            "path": self.path,
            "old_value": self.old_value,
            "new_value": self.new_value
        }


class DiffEngine:
    MAX_DEPTH = 10
    
    def __init__(
        self,
        ignore_order: bool = False,
        deep_compare: bool = True,
        max_depth: int = 10
    ):
        self.ignore_order = ignore_order
        self.deep_compare = deep_compare
        self.max_depth = min(max_depth, self.MAX_DEPTH)
    
    def compute_hash(self, data: Any) -> str:
        if isinstance(data, (dict, list)):
            serialized = json.dumps(data, sort_keys=True, default=str)
        else:
            serialized = str(data)
        return hashlib.sha256(serialized.encode()).hexdigest()
    
    def has_changed(self, old_data: Any, new_data: Any) -> bool:
        return self.compute_hash(old_data) != self.compute_hash(new_data)
    
    def diff(
        self,
        old_data: Any,
        new_data: Any,
        path: str = "",
        current_depth: int = 0
    ) -> List[DiffResult]:
        results = []
        
        if current_depth >= self.max_depth:
            if old_data != new_data:
                results.append(DiffResult(
                    ChangeType.CHANGED,
                    path,
                    old_data,
                    new_data
                ))
            return results
        
        if old_data is None and new_data is not None:
            results.append(DiffResult(ChangeType.ADDED, path, None, new_data))
            return results
        
        if old_data is not None and new_data is None:
            results.append(DiffResult(ChangeType.REMOVED, path, old_data, None))
            return results
        
        if type(old_data) != type(new_data):
            results.append(DiffResult(ChangeType.CHANGED, path, old_data, new_data))
            return results
        
        if isinstance(old_data, dict) and isinstance(new_data, dict):
            results.extend(self._diff_dicts(old_data, new_data, path, current_depth))
        elif isinstance(old_data, list) and isinstance(new_data, list):
            results.extend(self._diff_lists(old_data, new_data, path, current_depth))
        elif old_data != new_data:
            results.append(DiffResult(ChangeType.CHANGED, path, old_data, new_data))
        
        return results
    
    def _diff_dicts(
        self,
        old_dict: Dict,
        new_dict: Dict,
        path: str,
        current_depth: int
    ) -> List[DiffResult]:
        results = []
        all_keys = set(old_dict.keys()) | set(new_dict.keys())
        
        for key in all_keys:
            current_path = f"{path}.{key}" if path else key
            
            if key not in old_dict:
                results.append(DiffResult(
                    ChangeType.ADDED,
                    current_path,
                    None,
                    new_dict[key]
                ))
            elif key not in new_dict:
                results.append(DiffResult(
                    ChangeType.REMOVED,
                    current_path,
                    old_dict[key],
                    None
                ))
            elif self.deep_compare:
                results.extend(self.diff(
                    old_dict[key],
                    new_dict[key],
                    current_path,
                    current_depth + 1
                ))
            elif old_dict[key] != new_dict[key]:
                results.append(DiffResult(
                    ChangeType.CHANGED,
                    current_path,
                    old_dict[key],
                    new_dict[key]
                ))
        
        return results
    
    def _diff_lists(
        self,
        old_list: List,
        new_list: List,
        path: str,
        current_depth: int
    ) -> List[DiffResult]:
        results = []
        
        if self.ignore_order:
            old_hashes = {self.compute_hash(item): item for item in old_list}
            new_hashes = {self.compute_hash(item): item for item in new_list}
            
            added_hashes = set(new_hashes.keys()) - set(old_hashes.keys())
            removed_hashes = set(old_hashes.keys()) - set(new_hashes.keys())
            
            for h in added_hashes:
                results.append(DiffResult(
                    ChangeType.ADDED,
                    f"{path}[]",
                    None,
                    new_hashes[h]
                ))
            
            for h in removed_hashes:
                results.append(DiffResult(
                    ChangeType.REMOVED,
                    f"{path}[]",
                    old_hashes[h],
                    None
                ))
        else:
            max_len = max(len(old_list), len(new_list))
            
            for i in range(max_len):
                current_path = f"{path}[{i}]"
                
                if i >= len(old_list):
                    results.append(DiffResult(
                        ChangeType.ADDED,
                        current_path,
                        None,
                        new_list[i]
                    ))
                elif i >= len(new_list):
                    results.append(DiffResult(
                        ChangeType.REMOVED,
                        current_path,
                        old_list[i],
                        None
                    ))
                elif self.deep_compare:
                    results.extend(self.diff(
                        old_list[i],
                        new_list[i],
                        current_path,
                        current_depth + 1
                    ))
                elif old_list[i] != new_list[i]:
                    results.append(DiffResult(
                        ChangeType.CHANGED,
                        current_path,
                        old_list[i],
                        new_list[i]
                    ))
        
        return results
    
    def compute_list_diff(
        self,
        previous: List[Any],
        current: List[Any]
    ) -> List[DiffResult]:
        results = []
        
        prev_hashes = {}
        for item in previous:
            h = self.compute_hash(item)
            prev_hashes[h] = item
        
        curr_hashes = {}
        for item in current:
            h = self.compute_hash(item)
            curr_hashes[h] = item
        
        added_hashes = set(curr_hashes.keys()) - set(prev_hashes.keys())
        removed_hashes = set(prev_hashes.keys()) - set(curr_hashes.keys())
        
        for h in added_hashes:
            results.append(DiffResult(
                ChangeType.ADDED,
                "list_item",
                None,
                curr_hashes[h]
            ))
        
        for h in removed_hashes:
            results.append(DiffResult(
                ChangeType.REMOVED,
                "list_item",
                prev_hashes[h],
                None
            ))
        
        return results
    
    def summarize(self, diff_results: List[DiffResult]) -> Dict[str, int]:
        summary = {
            "added": 0,
            "removed": 0,
            "changed": 0,
            "total": 0
        }
        
        for result in diff_results:
            if result.change_type == ChangeType.ADDED:
                summary["added"] += 1
            elif result.change_type == ChangeType.REMOVED:
                summary["removed"] += 1
            elif result.change_type == ChangeType.CHANGED:
                summary["changed"] += 1
            summary["total"] += 1
        
        return summary
    
    def has_material_changes(self, diff_results: List[DiffResult]) -> bool:
        return len(diff_results) > 0
    
    def is_material_change(
        self,
        diff_results: List[DiffResult],
        threshold: int = 1
    ) -> bool:
        return len(diff_results) >= threshold


DiffCalculator = DiffEngine
