import json
import uuid
import logging
from typing import Dict, Any, List, Optional, Callable, Awaitable
from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel, Field

from app.mcp.tools import MCPToolRegistry, MCPToolParameter, MCPTool, create_default_registry

logger = logging.getLogger(__name__)


class MCPRequest(BaseModel):
    jsonrpc: str = "2.0"
    id: Optional[str] = None
    method: str
    params: Optional[Dict[str, Any]] = None


class MCPResponse(BaseModel):
    jsonrpc: str = "2.0"
    id: Optional[str] = None
    result: Optional[Any] = None
    error: Optional[Dict[str, Any]] = None


class MCPServer:
    def __init__(self, name: str = "parallel-web-systems", version: str = "1.0.0"):
        self.name = name
        self.version = version
        self.registry = create_default_registry()
        self.router = APIRouter(prefix="/v1beta/mcp", tags=["MCP"])
        self._setup_routes()
    
    def _setup_routes(self) -> None:
        @self.router.post("")
        async def handle_mcp_request(request: Request) -> Response:
            try:
                body = await request.json()
            except Exception:
                return self._error_response(None, -32700, "Parse error")
            
            if isinstance(body, list):
                responses = []
                for req in body:
                    response = await self._handle_single_request(req)
                    if response:
                        responses.append(response)
                return Response(
                    content=json.dumps(responses),
                    media_type="application/json"
                )
            else:
                response = await self._handle_single_request(body)
                return Response(
                    content=json.dumps(response) if response else "",
                    media_type="application/json"
                )
        
        @self.router.get("/tools")
        async def list_tools() -> Dict[str, Any]:
            return {
                "tools": self.registry.list_tools()
            }
    
    async def _handle_single_request(self, request_data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        try:
            req = MCPRequest(**request_data)
        except Exception:
            return self._error_response(None, -32600, "Invalid Request")
        
        method = req.method
        params = req.params or {}
        request_id = req.id
        
        if method == "initialize":
            return self._success_response(request_id, {
                "protocolVersion": "2024-11-05",
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": self.name,
                    "version": self.version
                }
            })
        
        elif method == "tools/list":
            tools = self.registry.list_tools()
            return self._success_response(request_id, {"tools": tools})
        
        elif method == "tools/call":
            tool_name = params.get("name")
            arguments = params.get("arguments", {})
            
            if not tool_name:
                return self._error_response(request_id, -32602, "Missing tool name")
            
            result = await self.registry.execute_tool(tool_name, arguments)
            
            if result.get("error"):
                return self._success_response(request_id, {
                    "content": [
                        {
                            "type": "text",
                            "text": f"Error: {result.get('message')}"
                        }
                    ],
                    "isError": True
                })
            
            return self._success_response(request_id, {
                "content": [
                    {
                        "type": "text",
                        "text": json.dumps(result.get("result"), indent=2)
                    }
                ]
            })
        
        elif method == "ping":
            return self._success_response(request_id, {})
        
        elif method == "notifications/initialized":
            return None
        
        else:
            return self._error_response(request_id, -32601, f"Method not found: {method}")
    
    def _success_response(self, request_id: Optional[str], result: Any) -> Dict[str, Any]:
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": result
        }
    
    def _error_response(self, request_id: Optional[str], code: int, message: str) -> Dict[str, Any]:
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {
                "code": code,
                "message": message
            }
        }

    def register_tool(
        self,
        name: str,
        description: str,
        parameters: List[MCPToolParameter],
        handler: Callable[..., Awaitable[Any]]
    ) -> None:
        self.registry.register(name, description, parameters, handler)
        logger.info(f"Registered MCP tool: {name}")

    def unregister_tool(self, name: str) -> bool:
        if name in self.registry.tools:
            del self.registry.tools[name]
            logger.info(f"Unregistered MCP tool: {name}")
            return True
        return False

    async def execute_tool(
        self,
        name: str,
        arguments: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        return await self.registry.execute_tool(name, arguments or {})

    def get_tool(self, name: str) -> Optional[Dict[str, Any]]:
        tool = self.registry.get_tool(name)
        if tool:
            return tool.to_schema()
        return None

    def list_tools(self) -> List[Dict[str, Any]]:
        return self.registry.list_tools()

    def has_tool(self, name: str) -> bool:
        return name in self.registry.tools

    def get_tool_count(self) -> int:
        return len(self.registry.tools)


class MCPClient:
    def __init__(self, server_url: str, server_name: str):
        self.server_url = server_url
        self.server_name = server_name
        self.available_tools: List[Dict[str, Any]] = []
        self.initialized = False
    
    async def initialize(self) -> bool:
        import httpx
        
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                response = await client.post(
                    self.server_url,
                    json={
                        "jsonrpc": "2.0",
                        "id": str(uuid.uuid4()),
                        "method": "initialize",
                        "params": {
                            "protocolVersion": "2024-11-05",
                            "capabilities": {},
                            "clientInfo": {
                                "name": "parallel-web-systems-client",
                                "version": "1.0.0"
                            }
                        }
                    }
                )
                
                result = response.json()
                
                if "error" not in result:
                    self.initialized = True
                    await self._fetch_tools()
                    return True
                
                return False
                
        except Exception:
            return False
    
    async def _fetch_tools(self) -> None:
        import httpx
        
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                response = await client.post(
                    self.server_url,
                    json={
                        "jsonrpc": "2.0",
                        "id": str(uuid.uuid4()),
                        "method": "tools/list"
                    }
                )
                
                result = response.json()
                
                if "result" in result and "tools" in result["result"]:
                    self.available_tools = result["result"]["tools"]
                    
        except Exception:
            pass
    
    async def call_tool(self, tool_name: str, arguments: Dict[str, Any]) -> Dict[str, Any]:
        import httpx
        
        if not self.initialized:
            await self.initialize()
        
        try:
            async with httpx.AsyncClient(timeout=60.0) as client:
                response = await client.post(
                    self.server_url,
                    json={
                        "jsonrpc": "2.0",
                        "id": str(uuid.uuid4()),
                        "method": "tools/call",
                        "params": {
                            "name": tool_name,
                            "arguments": arguments
                        }
                    }
                )
                
                result = response.json()
                
                if "error" in result:
                    return {
                        "error": True,
                        "message": result["error"].get("message", "Unknown error")
                    }
                
                if "result" in result and "content" in result["result"]:
                    content = result["result"]["content"]
                    if content and len(content) > 0:
                        text_content = content[0].get("text", "")
                        try:
                            return json.loads(text_content)
                        except json.JSONDecodeError:
                            return {"text": text_content}
                
                return result.get("result", {})
                
        except Exception as e:
            return {
                "error": True,
                "message": str(e)
            }
    
    def get_available_tools(self) -> List[str]:
        return [tool["name"] for tool in self.available_tools]
