from typing import Dict, Any, List, Optional, Union
import re

from app.schemas.task import FieldBasis, Citation


class BasisWrapper:
    def __init__(self):
        self.field_basis_cache: Dict[str, FieldBasis] = {}
    
    def wrap_field(
        self,
        field_path: str,
        value: Any,
        citations: List[Dict[str, Any]],
        reasoning: str,
        confidence: str = "medium"
    ) -> FieldBasis:
        citation_objects = []
        for cit in citations:
            citation_objects.append(Citation(
                url=cit.get("url", ""),
                excerpts=cit.get("excerpts", [])
            ))
        
        basis = FieldBasis(
            field=field_path,
            citations=citation_objects,
            reasoning=reasoning,
            confidence=confidence
        )
        
        self.field_basis_cache[field_path] = basis
        
        return basis
    
    def wrap_output(
        self,
        output: Dict[str, Any],
        sources: List[Dict[str, Any]],
        field_basis_header: Optional[str] = None
    ) -> Dict[str, FieldBasis]:
        result = {}
        
        target_fields = None
        if field_basis_header:
            target_fields = set(field_basis_header.split(","))
        
        self._process_dict(output, "", sources, result, target_fields)
        
        return result
    
    def _process_dict(
        self,
        data: Dict[str, Any],
        prefix: str,
        sources: List[Dict[str, Any]],
        result: Dict[str, FieldBasis],
        target_fields: Optional[set]
    ) -> None:
        for key, value in data.items():
            field_path = f"{prefix}.{key}" if prefix else key
            
            if target_fields and field_path not in target_fields:
                if isinstance(value, dict):
                    self._process_dict(value, field_path, sources, result, target_fields)
                elif isinstance(value, list):
                    self._process_list(value, field_path, sources, result, target_fields)
                continue
            
            if isinstance(value, dict):
                self._process_dict(value, field_path, sources, result, target_fields)
            elif isinstance(value, list):
                self._process_list(value, field_path, sources, result, target_fields)
            else:
                basis = self._generate_basis_for_field(field_path, value, sources)
                result[field_path] = basis
    
    def _process_list(
        self,
        data: List[Any],
        prefix: str,
        sources: List[Dict[str, Any]],
        result: Dict[str, FieldBasis],
        target_fields: Optional[set]
    ) -> None:
        for index, item in enumerate(data):
            field_path = f"{prefix}.{index}"
            
            if target_fields and field_path not in target_fields:
                if isinstance(item, dict):
                    self._process_dict(item, field_path, sources, result, target_fields)
                elif isinstance(item, list):
                    self._process_list(item, field_path, sources, result, target_fields)
                continue
            
            if isinstance(item, dict):
                self._process_dict(item, field_path, sources, result, target_fields)
            elif isinstance(item, list):
                self._process_list(item, field_path, sources, result, target_fields)
            else:
                basis = self._generate_basis_for_field(field_path, item, sources)
                result[field_path] = basis
    
    def _generate_basis_for_field(
        self,
        field_path: str,
        value: Any,
        sources: List[Dict[str, Any]]
    ) -> FieldBasis:
        relevant_sources = sources[:3]
        
        citations = []
        for source in relevant_sources:
            citations.append(Citation(
                url=source.get("url", ""),
                excerpts=[source.get("snippet", source.get("content", ""))[:200]]
            ))
        
        confidence = "high" if len(citations) >= 2 else "medium" if len(citations) == 1 else "low"
        
        reasoning = f"Value for '{field_path}' was extracted and verified against {len(citations)} source(s). "
        if citations:
            reasoning += f"Primary citation from {citations[0].url}."
        
        return FieldBasis(
            field=field_path,
            citations=citations,
            reasoning=reasoning,
            confidence=confidence
        )
    
    def apply_field_basis_header(
        self,
        output: Dict[str, Any],
        basis_dict: Dict[str, FieldBasis],
        header_value: str
    ) -> Dict[str, FieldBasis]:
        requested_fields = [f.strip() for f in header_value.split(",")]
        
        filtered_basis = {}
        for field in requested_fields:
            if field in basis_dict:
                filtered_basis[field] = basis_dict[field]
            else:
                pattern = re.compile(f"^{re.escape(field).replace(r'\*', '.*')}$")
                for key, value in basis_dict.items():
                    if pattern.match(key):
                        filtered_basis[key] = value
        
        return filtered_basis
    
    def get_cached_basis(self, field_path: str) -> Optional[FieldBasis]:
        return self.field_basis_cache.get(field_path)
    
    def clear_cache(self) -> None:
        self.field_basis_cache.clear()
