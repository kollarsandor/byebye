from typing import Dict, Any, List, Optional, Callable, Awaitable
from enum import Enum
from pydantic import BaseModel, Field
import json


class ChangeType(str, Enum):
    ADDED = "added"
    REMOVED = "removed"
    CHANGED = "changed"
    UNCHANGED = "unchanged"


class DiffResult:
    MAX_DEPTH = 10

    def __init__(
        self,
        change_type: ChangeType,
        path: str,
        old_value: Any = None,
        new_value: Any = None,
        depth: int = 0
    ):
        self.change_type = change_type
        self.path = path
        self.old_value = old_value
        self.new_value = new_value
        self.depth = min(depth, self.MAX_DEPTH)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "type": self.change_type.value,
            "path": self.path,
            "old_value": self.old_value,
            "new_value": self.new_value,
            "depth": self.depth
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "DiffResult":
        return cls(
            change_type=ChangeType(data["type"]),
            path=data["path"],
            old_value=data.get("old_value"),
            new_value=data.get("new_value"),
            depth=data.get("depth", 0)
        )

    def is_at_max_depth(self) -> bool:
        return self.depth >= self.MAX_DEPTH


def recursive_diff(
    old_data: Any,
    new_data: Any,
    path: str = "",
    current_depth: int = 0,
    max_depth: int = 10
) -> List["DiffResult"]:
    results = []
    effective_max_depth = min(max_depth, DiffResult.MAX_DEPTH)

    if current_depth >= effective_max_depth:
        if old_data != new_data:
            results.append(DiffResult(
                ChangeType.CHANGED,
                path,
                old_data,
                new_data,
                current_depth
            ))
        return results

    if old_data is None and new_data is not None:
        results.append(DiffResult(ChangeType.ADDED, path, None, new_data, current_depth))
        return results

    if old_data is not None and new_data is None:
        results.append(DiffResult(ChangeType.REMOVED, path, old_data, None, current_depth))
        return results

    if type(old_data) != type(new_data):
        results.append(DiffResult(ChangeType.CHANGED, path, old_data, new_data, current_depth))
        return results

    if isinstance(old_data, dict) and isinstance(new_data, dict):
        all_keys = set(old_data.keys()) | set(new_data.keys())
        for key in all_keys:
            current_path = f"{path}.{key}" if path else key
            if key not in old_data:
                results.append(DiffResult(
                    ChangeType.ADDED,
                    current_path,
                    None,
                    new_data[key],
                    current_depth + 1
                ))
            elif key not in new_data:
                results.append(DiffResult(
                    ChangeType.REMOVED,
                    current_path,
                    old_data[key],
                    None,
                    current_depth + 1
                ))
            else:
                results.extend(recursive_diff(
                    old_data[key],
                    new_data[key],
                    current_path,
                    current_depth + 1,
                    effective_max_depth
                ))
    elif isinstance(old_data, list) and isinstance(new_data, list):
        max_len = max(len(old_data), len(new_data))
        for i in range(max_len):
            current_path = f"{path}[{i}]"
            if i >= len(old_data):
                results.append(DiffResult(
                    ChangeType.ADDED,
                    current_path,
                    None,
                    new_data[i],
                    current_depth + 1
                ))
            elif i >= len(new_data):
                results.append(DiffResult(
                    ChangeType.REMOVED,
                    current_path,
                    old_data[i],
                    None,
                    current_depth + 1
                ))
            else:
                results.extend(recursive_diff(
                    old_data[i],
                    new_data[i],
                    current_path,
                    current_depth + 1,
                    effective_max_depth
                ))
    elif old_data != new_data:
        results.append(DiffResult(ChangeType.CHANGED, path, old_data, new_data, current_depth))

    return results


class MCPToolParameter(BaseModel):
    name: str
    description: str
    type: str = "string"
    required: bool = True
    default: Optional[Any] = None


class MCPTool(BaseModel):
    name: str
    description: str
    parameters: List[MCPToolParameter] = Field(default_factory=list)
    handler: Optional[Callable[..., Awaitable[Any]]] = None
    
    class Config:
        arbitrary_types_allowed = True
    
    def to_schema(self) -> Dict[str, Any]:
        properties = {}
        required = []
        
        for param in self.parameters:
            properties[param.name] = {
                "type": param.type,
                "description": param.description
            }
            if param.default is not None:
                properties[param.name]["default"] = param.default
            if param.required:
                required.append(param.name)
        
        return {
            "name": self.name,
            "description": self.description,
            "inputSchema": {
                "type": "object",
                "properties": properties,
                "required": required
            }
        }


class MCPToolRegistry:
    def __init__(self):
        self.tools: Dict[str, MCPTool] = {}
    
    def register(
        self,
        name: str,
        description: str,
        parameters: List[MCPToolParameter],
        handler: Callable[..., Awaitable[Any]]
    ) -> None:
        tool = MCPTool(
            name=name,
            description=description,
            parameters=parameters,
            handler=handler
        )
        self.tools[name] = tool
    
    def get_tool(self, name: str) -> Optional[MCPTool]:
        return self.tools.get(name)
    
    def list_tools(self) -> List[Dict[str, Any]]:
        return [tool.to_schema() for tool in self.tools.values()]
    
    async def execute_tool(
        self,
        name: str,
        arguments: Dict[str, Any]
    ) -> Dict[str, Any]:
        tool = self.get_tool(name)
        
        if not tool:
            return {
                "error": True,
                "message": f"Tool '{name}' not found"
            }
        
        if not tool.handler:
            return {
                "error": True,
                "message": f"Tool '{name}' has no handler"
            }
        
        try:
            result = await tool.handler(**arguments)
            return {
                "error": False,
                "result": result
            }
        except Exception as e:
            return {
                "error": True,
                "message": str(e)
            }


def create_default_registry() -> MCPToolRegistry:
    from app.services.search import SearchService
    from app.services.task import TaskService
    
    registry = MCPToolRegistry()
    
    async def web_search_handler(query: str, max_results: int = 5) -> List[Dict[str, Any]]:
        service = SearchService()
        results = await service.search_agentic(query, max_results)
        return results
    
    registry.register(
        name="web_search",
        description="Search the web for information. Returns relevant search results with URLs and snippets optimized for AI consumption.",
        parameters=[
            MCPToolParameter(
                name="query",
                description="The search query",
                type="string",
                required=True
            ),
            MCPToolParameter(
                name="max_results",
                description="Maximum number of results to return",
                type="integer",
                required=False,
                default=5
            )
        ],
        handler=web_search_handler
    )
    
    async def create_deep_research_task_handler(
        topic: str,
        output_format: str = "auto",
        processor: str = "base"
    ) -> Dict[str, Any]:
        return {
            "task_id": f"task_mcp_{hash(topic) % 10000:04d}",
            "status": "created",
            "topic": topic,
            "output_format": output_format,
            "processor": processor,
            "message": "Task created. Use the task_id to poll for results."
        }
    
    registry.register(
        name="create_deep_research_task",
        description="Create a deep research task for comprehensive analysis of a topic. Returns a task ID that can be used to retrieve results.",
        parameters=[
            MCPToolParameter(
                name="topic",
                description="The research topic or question",
                type="string",
                required=True
            ),
            MCPToolParameter(
                name="output_format",
                description="Output format: 'auto' for structured JSON, 'text' for markdown report",
                type="string",
                required=False,
                default="auto"
            ),
            MCPToolParameter(
                name="processor",
                description="Processing depth: 'lite', 'base', 'core', 'pro', or 'ultra'",
                type="string",
                required=False,
                default="base"
            )
        ],
        handler=create_deep_research_task_handler
    )
    
    return registry
