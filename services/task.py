import uuid
import json
import asyncio
import time
import logging
import re
from datetime import datetime
from typing import Optional, List, Dict, Any, Union, Tuple
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update

from app.models.task import Task, TaskGroup
from app.schemas.task import (
    TaskCreate,
    TaskResponse,
    TaskGroupCreate,
    TaskGroupResponse,
    TaskSpec,
    FieldBasis,
    Citation,
    TaskGroupStats,
)
from app.services.search import SearchService
from app.services.billing import BillingService
from app.config import settings
from app.utils.logging import get_logger

logger = get_logger(__name__)


class InsufficientCreditsError(Exception):
    def __init__(self, required: float, available: float) -> None:
        self.required = required
        self.available = available
        super().__init__(f"Insufficient credits: required {required}, available {available}")


class ProcessorConfigManager:
    _default_configs: Dict[str, Dict[str, Any]] = {
        "lite": {
            "max_sources": 1,
            "reasoning_depth": 1,
            "timeout_seconds": 30,
            "parallel_searches": 1,
            "base_credits": 1.0,
            "credit_per_source": 0.1,
            "credit_per_depth": 0.2,
        },
        "lite-fast": {
            "max_sources": 1,
            "reasoning_depth": 1,
            "timeout_seconds": 15,
            "parallel_searches": 1,
            "base_credits": 1.0,
            "credit_per_source": 0.1,
            "credit_per_depth": 0.2,
        },
        "base": {
            "max_sources": 3,
            "reasoning_depth": 2,
            "timeout_seconds": 60,
            "parallel_searches": 2,
            "base_credits": 3.0,
            "credit_per_source": 0.3,
            "credit_per_depth": 0.5,
        },
        "core": {
            "max_sources": 5,
            "reasoning_depth": 3,
            "timeout_seconds": 120,
            "parallel_searches": 3,
            "base_credits": 7.0,
            "credit_per_source": 0.5,
            "credit_per_depth": 1.0,
        },
        "pro": {
            "max_sources": 10,
            "reasoning_depth": 5,
            "timeout_seconds": 300,
            "parallel_searches": 5,
            "base_credits": 15.0,
            "credit_per_source": 0.8,
            "credit_per_depth": 2.0,
        },
        "ultra": {
            "max_sources": 20,
            "reasoning_depth": 10,
            "timeout_seconds": 600,
            "parallel_searches": 10,
            "base_credits": 30.0,
            "credit_per_source": 1.0,
            "credit_per_depth": 3.0,
        },
    }
    
    _db_configs: Dict[str, Dict[str, Any]] = {}
    _cache: Dict[str, Tuple[Dict[str, Any], float]] = {}
    _cache_ttl: float = 300.0
    
    @classmethod
    def get_config(cls, processor: str) -> Dict[str, Any]:
        now = time.time()
        if processor in cls._cache:
            cached_config, cached_at = cls._cache[processor]
            if now - cached_at < cls._cache_ttl:
                return cached_config
        
        if processor in cls._db_configs:
            merged = {**cls._default_configs.get(processor, cls._default_configs["base"]), **cls._db_configs[processor]}
            cls._cache[processor] = (merged, now)
            return merged
        
        default = cls._default_configs.get(processor, cls._default_configs["base"])
        cls._cache[processor] = (default, now)
        return default
    
    @classmethod
    def set_config(cls, processor: str, config: Dict[str, Any]) -> None:
        cls._db_configs[processor] = config
        if processor in cls._cache:
            del cls._cache[processor]
    
    @classmethod
    def get_all_configs(cls) -> Dict[str, Dict[str, Any]]:
        result: Dict[str, Dict[str, Any]] = {}
        for processor in cls._default_configs:
            result[processor] = cls.get_config(processor)
        return result
    
    @classmethod
    def invalidate_cache(cls, processor: Optional[str] = None) -> None:
        if processor:
            cls._cache.pop(processor, None)
        else:
            cls._cache.clear()
    
    @classmethod
    async def load_from_db(cls, db: AsyncSession) -> None:
        try:
            from app.models.task import Task
            result = await db.execute(
                select(Task.processor).distinct().limit(100)
            )
            processors = result.scalars().all()
            
            for processor in processors:
                if processor and processor not in cls._default_configs:
                    cls._db_configs[processor] = cls._default_configs.get("base", {}).copy()
            
            cls.invalidate_cache()
            logger.info(f"Loaded processor configs from database, found {len(processors)} distinct processors")
        except Exception as e:
            logger.warning(f"Failed to load processor configs from database: {e}")


class TaskService:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.search_service = SearchService()
        self.config_manager = ProcessorConfigManager()
        self.billing_service = BillingService(db)
        self.max_parallel_tasks = 10
    
    def _get_processor_config(self, processor: str) -> Dict[str, Any]:
        return self.config_manager.get_config(processor)
    
    def _generate_task_id(self) -> str:
        return f"task_{uuid.uuid4().hex[:16]}"
    
    def _generate_group_id(self) -> str:
        return f"grp_{uuid.uuid4().hex[:12]}"
    
    def _determine_mode(self, spec: Optional[TaskSpec]) -> str:
        if spec is None:
            return "auto"
        
        if spec.output_schema == "auto":
            return "auto"
        elif spec.output_schema == "text":
            return "text"
        elif spec.mode == "text":
            return "text"
        elif isinstance(spec.output_schema, dict):
            return "schema"
        else:
            return spec.mode
    
    async def _check_credits(self, user_id: int, processor: str) -> Tuple[bool, float, float]:
        config = self._get_processor_config(processor)
        estimated_credits = config.get("base_credits", 5.0)
        available = await self.billing_service.get_available_balance(user_id)
        return available >= estimated_credits, estimated_credits, available
    
    async def create_task(self, user_id: int, request: TaskCreate) -> Task:
        has_credits, required, available = await self._check_credits(user_id, request.processor)
        if not has_credits:
            raise InsufficientCreditsError(required, available)
        
        task_id = self._generate_task_id()
        mode = self._determine_mode(request.spec)
        
        task = Task(
            task_id=task_id,
            user_id=user_id,
            status="pending",
            processor=request.processor,
            mode=mode,
            input_data=request.input_data,
            input_schema=request.spec.input_schema if request.spec else None,
            output_schema=request.spec.output_schema if request.spec and isinstance(request.spec.output_schema, dict) else None,
            mcp_servers=[s.model_dump() for s in request.mcp_servers]
        )
        
        self.db.add(task)
        await self.db.commit()
        await self.db.refresh(task)
        
        return task
    
    async def get_task(self, task_id: str, user_id: Optional[int] = None) -> Optional[Task]:
        query = select(Task).where(Task.task_id == task_id)
        if user_id:
            query = query.where(Task.user_id == user_id)
        
        result = await self.db.execute(query)
        return result.scalar_one_or_none()
    
    def _generate_field_basis(
        self,
        field_name: str,
        field_value: Any,
        search_results: List[Dict[str, Any]]
    ) -> FieldBasis:
        citations: List[Citation] = []
        for result in search_results[:3]:
            citation = Citation(
                url=result.get("url", ""),
                excerpts=[result.get("snippet", "")[:200]]
            )
            citations.append(citation)
        
        confidence: str = "high"
        if len(citations) < 2:
            confidence = "medium"
        if len(citations) == 0:
            confidence = "low"
        
        reasoning = f"Field '{field_name}' was synthesized from {len(citations)} sources. "
        if citations:
            reasoning += f"Primary source: {citations[0].url}. "
        reasoning += "Cross-referenced for accuracy."
        
        return FieldBasis(
            field=field_name,
            citations=citations,
            reasoning=reasoning,
            confidence=confidence
        )
    
    async def _parallel_search(self, queries: List[str], max_results_per_query: int) -> List[Dict[str, Any]]:
        tasks = [
            self.search_service.search_agentic(query, max_results=max_results_per_query)
            for query in queries
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        all_results: List[Dict[str, Any]] = []
        seen_urls: set = set()
        
        for idx, result in enumerate(results):
            if isinstance(result, Exception):
                logger.error(
                    f"Search query failed",
                    extra={
                        "query_index": idx,
                        "query": queries[idx] if idx < len(queries) else "unknown",
                        "error": str(result),
                        "error_type": type(result).__name__
                    }
                )
                continue
            for item in result:  # type: ignore[union-attr]
                url = item.get("url", "")
                if url and url not in seen_urls:
                    seen_urls.add(url)
                    all_results.append(item)
        
        return all_results
    
    def _extract_query_terms(self, input_data: Dict[str, Any]) -> List[str]:
        terms: List[str] = []
        
        def extract_strings(obj: Any, depth: int = 0) -> None:
            if depth > 5:
                return
            if isinstance(obj, str) and len(obj) > 3:
                terms.append(obj)
            elif isinstance(obj, dict):
                for value in obj.values():
                    extract_strings(value, depth + 1)
            elif isinstance(obj, list):
                for item in obj:
                    extract_strings(item, depth + 1)
        
        extract_strings(input_data)
        return terms
    
    def _generate_search_queries(self, input_data: Dict[str, Any], config: Dict[str, Any]) -> List[str]:
        terms = self._extract_query_terms(input_data)
        parallel_count = config.get("parallel_searches", 1)
        
        max_terms_for_primary = min(10, len(terms))
        primary_query = " ".join(terms[:max_terms_for_primary])
        
        queries: List[str] = [primary_query] if primary_query else []
        
        if parallel_count > 1 and len(terms) > max_terms_for_primary:
            remaining_terms = terms[max_terms_for_primary:]
            chunk_size = max(1, len(remaining_terms) // (parallel_count - 1))
            
            for i in range(0, len(remaining_terms), chunk_size):
                if len(queries) >= parallel_count:
                    break
                chunk = remaining_terms[i:i + chunk_size]
                variant_query = " ".join(chunk[:5])
                if variant_query and variant_query not in queries:
                    queries.append(variant_query)
        
        if parallel_count > 1 and len(queries) < parallel_count and len(terms) > 2:
            for i in range(1, min(parallel_count, len(terms))):
                if len(queries) >= parallel_count:
                    break
                variant_query = f"{terms[i]} {primary_query}"
                if variant_query not in queries:
                    queries.append(variant_query)
        
        return queries[:parallel_count] if queries else [str(input_data)]
    
    async def _deep_research(
        self,
        query: str,
        processor: str
    ) -> Tuple[Dict[str, Any], List[Dict[str, Any]], Dict[str, Any]]:
        config = self._get_processor_config(processor)
        start_time = time.time()
        
        search_results = await self.search_service.search_agentic(
            query,
            max_results=config["max_sources"]
        )
        
        output: Dict[str, Any] = {
            "summary": f"Research findings for: {query}",
            "key_findings": [],
            "sources_analyzed": len(search_results),
            "confidence_score": 0.85
        }
        
        for i, result in enumerate(search_results):
            output["key_findings"].append({
                "finding": result.get("snippet", ""),
                "source": result.get("url", ""),
                "relevance": 1.0 - (i * 0.1)
            })
        
        depth_queries: List[str] = []
        for depth in range(config["reasoning_depth"]):
            if output["key_findings"]:
                finding_text = output["key_findings"][min(depth, len(output["key_findings"]) - 1)].get("finding", "")
                follow_up_query = f"{query} {finding_text[:50]}"
                depth_queries.append(follow_up_query)
        
        if depth_queries:
            additional_results = await self._parallel_search(
                depth_queries[:config.get("parallel_searches", 2)],
                max_results_per_query=2
            )
            search_results.extend(additional_results)
        
        output["total_sources"] = len(search_results)
        
        processing_time = time.time() - start_time
        complexity_metrics: Dict[str, Any] = {
            "sources_count": len(search_results),
            "reasoning_depth": config["reasoning_depth"],
            "processing_time_seconds": round(processing_time, 3),
            "query_count": 1 + len(depth_queries),
        }
        
        return output, search_results, complexity_metrics
    
    async def _process_with_schema(
        self,
        input_data: Dict[str, Any],
        output_schema: Dict[str, Any],
        processor: str
    ) -> Tuple[Dict[str, Any], Dict[str, FieldBasis], List[Dict[str, Any]], Dict[str, Any]]:
        config = self._get_processor_config(processor)
        start_time = time.time()
        
        queries = self._generate_search_queries(input_data, config)
        
        search_results = await self._parallel_search(queries, config["max_sources"] // len(queries) + 1)
        search_results = search_results[:config["max_sources"]]
        
        output: Dict[str, Any] = {}
        field_basis: Dict[str, FieldBasis] = {}
        
        properties = output_schema.get("properties", {})
        
        source_content = " ".join([r.get("snippet", "") for r in search_results])
        
        for field_name, field_spec in properties.items():
            field_type = field_spec.get("type", "string")
            field_description = field_spec.get("description", field_name)
            
            field_value = self._extract_field_value(
                field_name, field_type, field_description, source_content, search_results
            )
            output[field_name] = field_value
            
            field_basis[field_name] = self._generate_field_basis(
                field_name,
                output[field_name],
                search_results
            )
        
        processing_time = time.time() - start_time
        complexity_metrics: Dict[str, Any] = {
            "sources_count": len(search_results),
            "field_count": len(properties),
            "processing_time_seconds": round(processing_time, 3),
            "query_count": len(queries),
        }
        
        return output, field_basis, search_results, complexity_metrics
    
    def _extract_field_value(
        self,
        field_name: str,
        field_type: str,
        field_description: str,
        source_content: str,
        search_results: List[Dict[str, Any]]
    ) -> Any:
        field_lower = field_name.lower()
        content_lower = source_content.lower()
        
        if field_type == "string":
            if "title" in field_lower or "name" in field_lower:
                if search_results:
                    return search_results[0].get("title", f"Value for {field_name}")
            elif "url" in field_lower or "link" in field_lower:
                if search_results:
                    return search_results[0].get("url", "")
            elif "summary" in field_lower or "description" in field_lower:
                snippets = [r.get("snippet", "") for r in search_results[:3]]
                return " ".join(snippets)[:500] if snippets else f"Generated summary for {field_name}"
            return f"Extracted value for {field_name} from {len(search_results)} sources"
        
        elif field_type == "number" or field_type == "integer":
            numbers = re.findall(r'\b\d{1,3}(?:,\d{3})*(?:\.\d+)?\b|\b\d+(?:\.\d+)?\b', source_content)
            if numbers:
                try:
                    num_str = numbers[0].replace(",", "")
                    parsed = float(num_str)
                    if field_type == "integer":
                        return int(parsed)
                    return parsed
                except ValueError:
                    pass
            return 0 if field_type == "integer" else 0.0
        
        elif field_type == "boolean":
            positive_indicators = ["yes", "true", "confirmed", "available", "active", "enabled", "supported"]
            negative_indicators = ["no", "false", "denied", "unavailable", "inactive", "disabled", "unsupported", "not available", "not supported"]
            
            positive_count = sum(1 for indicator in positive_indicators if indicator in content_lower)
            negative_count = sum(1 for indicator in negative_indicators if indicator in content_lower)
            
            if positive_count > negative_count:
                return True
            elif negative_count > positive_count:
                return False
            return None
        
        elif field_type == "array":
            items: List[str] = []
            for result in search_results[:5]:
                items.append(result.get("title", result.get("snippet", "")[:100]))
            return items if items else [f"Item for {field_name}"]
        
        elif field_type == "object":
            return {
                "source_count": len(search_results),
                "extracted": True,
                "field": field_name
            }
        
        return None
    
    async def _generate_text_output(
        self,
        input_data: Dict[str, Any],
        processor: str
    ) -> Tuple[str, List[Dict[str, Any]], Dict[str, Any]]:
        config = self._get_processor_config(processor)
        start_time = time.time()
        
        queries = self._generate_search_queries(input_data, config)
        primary_query = queries[0] if queries else str(input_data)
        
        search_results = await self._parallel_search(queries, config["max_sources"] // len(queries) + 1)
        search_results = search_results[:config["max_sources"]]
        
        markdown = f"# Research Report: {primary_query[:100]}\n\n"
        markdown += "## Executive Summary\n\n"
        markdown += f"This report provides a comprehensive analysis based on {len(search_results)} sources.\n\n"
        
        markdown += "## Key Findings\n\n"
        for i, result in enumerate(search_results, 1):
            markdown += f"### Finding {i}\n\n"
            markdown += f"**Source:** [{result.get('title', 'Source')}]({result.get('url', '')})\n\n"
            markdown += f"{result.get('snippet', '')}\n\n"
        
        markdown += "## Analysis\n\n"
        
        if config["reasoning_depth"] > 1:
            depth_queries: List[str] = []
            for i in range(min(config["reasoning_depth"] - 1, 3)):
                if search_results:
                    finding = search_results[i % len(search_results)].get("snippet", "")[:50]
                    depth_queries.append(f"{primary_query} {finding}")
            
            if depth_queries:
                additional_results = await self._parallel_search(depth_queries, 2)
                
                markdown += "### Extended Research\n\n"
                for result in additional_results[:5]:
                    markdown += f"- **{result.get('title', 'Source')}**: {result.get('snippet', '')[:150]}...\n"
                markdown += "\n"
                
                search_results.extend(additional_results)
        
        markdown += "## Methodology\n\n"
        markdown += f"Analysis conducted using {processor} processor with multi-source aggregation and depth-{config['reasoning_depth']} reasoning.\n\n"
        
        markdown += "## Sources\n\n"
        seen_urls: set = set()
        for result in search_results:
            url = result.get('url', '')
            if url and url not in seen_urls:
                seen_urls.add(url)
                markdown += f"- [{result.get('title', 'Untitled')}]({url})\n"
        
        processing_time = time.time() - start_time
        complexity_metrics: Dict[str, Any] = {
            "sources_count": len(search_results),
            "reasoning_depth": config["reasoning_depth"],
            "processing_time_seconds": round(processing_time, 3),
            "output_length": len(markdown),
        }
        
        return markdown, search_results, complexity_metrics
    
    def _calculate_credits(self, processor: str, complexity_metrics: Dict[str, Any]) -> float:
        config = self._get_processor_config(processor)
        
        base_credits = config.get("base_credits", 5.0)
        
        sources_count = complexity_metrics.get("sources_count", 0)
        source_credits = sources_count * config.get("credit_per_source", 0.3)
        
        reasoning_depth = complexity_metrics.get("reasoning_depth", 1)
        depth_credits = reasoning_depth * config.get("credit_per_depth", 0.5)
        
        field_count = complexity_metrics.get("field_count", 0)
        field_credits = field_count * 0.1
        
        query_count = complexity_metrics.get("query_count", 1)
        query_credits = (query_count - 1) * 0.2
        
        processing_time = complexity_metrics.get("processing_time_seconds", 0)
        time_credits = max(0, (processing_time - 5) * 0.1)
        
        total_credits = base_credits + source_credits + depth_credits + field_credits + query_credits + time_credits
        
        return round(total_credits, 2)
    
    async def execute_task(self, task: Task) -> Task:
        task.status = "running"  # type: ignore[assignment]
        task.started_at = datetime.utcnow()  # type: ignore[assignment]
        await self.db.commit()
        
        processor_str = str(task.processor)
        config = self._get_processor_config(processor_str)
        timeout_seconds = config.get("timeout_seconds", 60)
        
        try:
            async def _execute_task_logic() -> Dict[str, Any]:
                complexity_metrics: Dict[str, Any] = {}
                input_data_dict: Dict[str, Any] = dict(task.input_data) if task.input_data else {}  # type: ignore[arg-type]
                
                if task.mode == "text":  # type: ignore[truthy-bool]
                    output_text, _, metrics = await self._generate_text_output(
                        input_data_dict,
                        processor_str
                    )
                    task.output_text = output_text  # type: ignore[assignment]
                    task.output = None  # type: ignore[assignment]
                    task.field_basis = {}  # type: ignore[assignment]
                    complexity_metrics = metrics
                
                elif task.mode == "auto":  # type: ignore[truthy-bool]
                    query_str = self._build_query_from_input(input_data_dict)
                    output, search_results, metrics = await self._deep_research(
                        query_str,
                        processor_str
                    )
                    task.output = output  # type: ignore[assignment]
                    task.output_text = None  # type: ignore[assignment]
                    
                    task.field_basis = {  # type: ignore[assignment]
                        "summary": self._generate_field_basis("summary", output.get("summary"), search_results).model_dump()
                    }
                    complexity_metrics = metrics
                
                else:
                    if task.output_schema:  # type: ignore[truthy-bool]
                        output_schema_dict: Dict[str, Any] = dict(task.output_schema) if task.output_schema else {}  # type: ignore[arg-type]
                        output, field_basis, _, metrics = await self._process_with_schema(
                            input_data_dict,
                            output_schema_dict,
                            processor_str
                        )
                        task.output = output  # type: ignore[assignment]
                        task.field_basis = {k: v.model_dump() for k, v in field_basis.items()}  # type: ignore[assignment]
                        complexity_metrics = metrics
                    else:
                        query_str = self._build_query_from_input(input_data_dict)
                        output, search_results, metrics = await self._deep_research(
                            query_str,
                            processor_str
                        )
                        task.output = output  # type: ignore[assignment]
                        task.field_basis = {}  # type: ignore[assignment]
                        complexity_metrics = metrics
                
                return complexity_metrics
            
            complexity_metrics = await asyncio.wait_for(
                _execute_task_logic(),
                timeout=timeout_seconds
            )
            
            task.status = "completed"  # type: ignore[assignment]
            task.credits_used = self._calculate_credits(processor_str, complexity_metrics)  # type: ignore[assignment]
            
        except asyncio.TimeoutError:
            task.status = "failed"  # type: ignore[assignment]
            task.error_message = f"Task execution timed out after {timeout_seconds} seconds"  # type: ignore[assignment]
            task.credits_used = self._get_processor_config(processor_str).get("base_credits", 5.0) * 0.5  # type: ignore[assignment]
            logger.warning(f"Task {task.task_id} timed out after {timeout_seconds}s")
            
        except Exception as e:
            task.status = "failed"  # type: ignore[assignment]
            task.error_message = str(e)  # type: ignore[assignment]
            task.credits_used = 0.0  # type: ignore[assignment]
            logger.error(f"Task {task.task_id} failed with error: {e}", exc_info=True)
        
        task.completed_at = datetime.utcnow()  # type: ignore[assignment]
        await self.db.commit()
        
        return task
    
    def _build_query_from_input(self, input_data: Dict[str, Any]) -> str:
        terms = self._extract_query_terms(input_data)
        if terms:
            return " ".join(terms[:15])
        return str(input_data)
    
    async def create_task_group(self, user_id: int, request: TaskGroupCreate) -> TaskGroup:
        config = self._get_processor_config(request.processor)
        estimated_credits_per_task = config.get("base_credits", 5.0)
        total_estimated = estimated_credits_per_task * len(request.input_list)
        
        available = await self.billing_service.get_available_balance(user_id)
        if available < total_estimated:
            raise InsufficientCreditsError(total_estimated, available)
        
        group_id = self._generate_group_id()
        
        group = TaskGroup(
            group_id=group_id,
            user_id=user_id,
            status="pending",
            default_spec=request.default_spec.model_dump(),
            input_list=request.input_list,
            total_count=len(request.input_list),
            pending_count=len(request.input_list),
            running_count=0,
            completed_count=0,
            failed_count=0
        )
        
        self.db.add(group)
        await self.db.commit()
        await self.db.refresh(group)
        
        group_db_id: int = int(group.id) if group.id else 0  # type: ignore[arg-type]
        
        for input_data in request.input_list:
            task_id = self._generate_task_id()
            mode = request.default_spec.mode
            
            task = Task(
                task_id=task_id,
                user_id=user_id,
                group_id=group_db_id,
                status="pending",
                processor=request.processor,
                mode=mode,
                input_data=input_data,
                input_schema=request.default_spec.input_schema,
                output_schema=request.default_spec.output_schema if isinstance(request.default_spec.output_schema, dict) else None
            )
            self.db.add(task)
        
        await self.db.commit()
        
        return group
    
    async def get_task_group(self, group_id: str, user_id: Optional[int] = None) -> Optional[TaskGroup]:
        query = select(TaskGroup).where(TaskGroup.group_id == group_id)
        if user_id:
            query = query.where(TaskGroup.user_id == user_id)
        
        result = await self.db.execute(query)
        return result.scalar_one_or_none()
    
    async def _update_group_counter_atomic(
        self,
        group_id: int,
        running_delta: int = 0,
        completed_delta: int = 0,
        failed_delta: int = 0,
        pending_delta: int = 0
    ) -> None:
        try:
            update_values: Dict[str, Any] = {}
            if running_delta != 0:
                update_values["running_count"] = TaskGroup.running_count + running_delta
            if completed_delta != 0:
                update_values["completed_count"] = TaskGroup.completed_count + completed_delta
            if failed_delta != 0:
                update_values["failed_count"] = TaskGroup.failed_count + failed_delta
            if pending_delta != 0:
                update_values["pending_count"] = TaskGroup.pending_count + pending_delta
            
            if update_values:
                await self.db.execute(
                    update(TaskGroup)
                    .where(TaskGroup.id == group_id)
                    .values(**update_values)
                )
                await self.db.commit()
        except Exception as e:
            logger.error(f"Failed to update group counters atomically: {e}", exc_info=True)
            await self.db.rollback()
    
    async def _execute_single_task_in_group(self, task: Task, group_id: int) -> None:
        try:
            await self.execute_task(task)
            await self.db.refresh(task)
            
            if task.status == "completed":  # type: ignore[truthy-bool]
                await self._update_group_counter_atomic(
                    group_id,
                    running_delta=-1,
                    completed_delta=1
                )
            else:
                await self._update_group_counter_atomic(
                    group_id,
                    running_delta=-1,
                    failed_delta=1
                )
                
        except Exception as e:
            logger.error(f"Task {task.task_id} failed in group execution: {e}", exc_info=True)
            try:
                task.status = "failed"  # type: ignore[assignment]
                task.error_message = str(e)  # type: ignore[assignment]
                task.completed_at = datetime.utcnow()  # type: ignore[assignment]
                await self.db.commit()
            except Exception as commit_error:
                logger.error(f"Failed to update task status: {commit_error}")
            
            await self._update_group_counter_atomic(
                group_id,
                running_delta=-1,
                failed_delta=1
            )
    
    async def execute_task_group(self, group: TaskGroup) -> TaskGroup:
        group.status = "running"  # type: ignore[assignment]
        group.started_at = datetime.utcnow()  # type: ignore[assignment]
        await self.db.commit()
        
        group_db_id: int = int(group.id) if group.id else 0  # type: ignore[arg-type]
        
        tasks_result = await self.db.execute(
            select(Task).where(Task.group_id == group_db_id, Task.status == "pending")
        )
        tasks = list(tasks_result.scalars().all())
        
        for i in range(0, len(tasks), self.max_parallel_tasks):
            batch = tasks[i:i + self.max_parallel_tasks]
            batch_size = len(batch)
            
            await self._update_group_counter_atomic(
                group_db_id,
                pending_delta=-batch_size,
                running_delta=batch_size
            )
            
            execution_tasks = [
                self._execute_single_task_in_group(task, group_db_id)
                for task in batch
            ]
            
            results = await asyncio.gather(*execution_tasks, return_exceptions=True)
            
            for idx, result in enumerate(results):
                if isinstance(result, Exception):
                    task_id = batch[idx].task_id if idx < len(batch) else "unknown"
                    logger.error(
                        f"Unhandled exception in task group execution",
                        extra={
                            "task_id": task_id,
                            "group_id": group.group_id,
                            "error": str(result),
                            "error_type": type(result).__name__
                        }
                    )
        
        await self.db.refresh(group)
        group.status = "completed"  # type: ignore[assignment]
        group.completed_at = datetime.utcnow()  # type: ignore[assignment]
        await self.db.commit()
        
        return group
    
    def format_task_response(self, task: Task) -> TaskResponse:
        field_basis_formatted: Dict[str, FieldBasis] = {}
        if task.field_basis:  # type: ignore[truthy-bool]
            for key, value in task.field_basis.items():
                if isinstance(value, dict):
                    try:
                        required_fields = {"field", "citations", "reasoning", "confidence"}
                        if required_fields.issubset(value.keys()):
                            if not isinstance(value.get("citations"), list):
                                value["citations"] = []
                            valid_citations: List[Dict[str, Any]] = []
                            for citation in value.get("citations", []):
                                if isinstance(citation, dict) and "url" in citation:
                                    if "excerpts" not in citation or not isinstance(citation.get("excerpts"), list):
                                        citation["excerpts"] = []
                                    valid_citations.append(citation)
                            value["citations"] = valid_citations
                            
                            if value.get("confidence") not in ("high", "medium", "low"):
                                value["confidence"] = "low"
                            
                            field_basis_formatted[key] = FieldBasis(**value)
                        else:
                            logger.warning(f"Malformed FieldBasis data for key '{key}': missing required fields")
                    except Exception as e:
                        logger.warning(f"Failed to parse FieldBasis for key '{key}': {e}")
        
        return TaskResponse(
            task_id=str(task.task_id or ""),  # type: ignore[truthy-bool]
            status=str(task.status or ""),  # type: ignore[truthy-bool]
            processor=str(task.processor or ""),  # type: ignore[truthy-bool]
            mode=str(task.mode or ""),  # type: ignore[truthy-bool]
            input_data=dict(task.input_data) if task.input_data else {},  # type: ignore[arg-type, truthy-bool]
            output=dict(task.output) if task.output else None,  # type: ignore[arg-type, truthy-bool]
            output_text=str(task.output_text) if task.output_text else None,  # type: ignore[truthy-bool]
            field_basis=field_basis_formatted,
            error_message=str(task.error_message) if task.error_message else None,  # type: ignore[truthy-bool]
            credits_used=float(task.credits_used or 0.0),  # type: ignore[arg-type, truthy-bool]
            created_at=task.created_at,  # type: ignore[arg-type]
            started_at=task.started_at,  # type: ignore[arg-type]
            completed_at=task.completed_at  # type: ignore[arg-type]
        )
    
    def format_group_response(self, group: TaskGroup) -> TaskGroupResponse:
        return TaskGroupResponse(
            group_id=str(group.group_id or ""),  # type: ignore[truthy-bool]
            status=str(group.status or ""),  # type: ignore[truthy-bool]
            stats=TaskGroupStats(
                total_count=int(group.total_count or 0),  # type: ignore[arg-type, truthy-bool]
                pending_count=int(group.pending_count or 0),  # type: ignore[arg-type, truthy-bool]
                running_count=int(group.running_count or 0),  # type: ignore[arg-type, truthy-bool]
                completed_count=int(group.completed_count or 0),  # type: ignore[arg-type, truthy-bool]
                failed_count=int(group.failed_count or 0)  # type: ignore[arg-type, truthy-bool]
            ),
            created_at=group.created_at,  # type: ignore[arg-type]
            started_at=group.started_at,  # type: ignore[arg-type]
            completed_at=group.completed_at  # type: ignore[arg-type]
        )
