"""MCP Events methods through the SDK's public extension/middleware interfaces."""

from __future__ import annotations

import asyncio

from mcp import types
from mcp.server.extension import Extension, MethodBinding
from mcp.shared.exceptions import MCPError
from pydantic import ConfigDict

from folded.events import event_definition
from folded.model import DeliveryError


class EventParams(types.RequestParams):
    model_config = ConfigDict(extra="allow", populate_by_name=True)


class CoordinatorEvents(Extension):
    identifier = "space.folded/events"

    def __init__(self, client) -> None:
        self.client = client

    def methods(self):
        return [
            MethodBinding("events/list", types.RequestParams, self.list),
            MethodBinding("events/subscribe", EventParams, self.subscribe),
            MethodBinding("events/unsubscribe", EventParams, self.unsubscribe),
        ]

    async def list(self, ctx, params):
        return {"events": [event_definition()]}

    async def _invoke(self, operation, params):
        data = params.model_dump(by_alias=True, exclude_none=True)
        data.pop("_meta", None)
        arguments = data.get("arguments")
        nexus = arguments.get("nexus_id") if isinstance(arguments, dict) else None
        if not nexus:
            raise MCPError(code=-32602, message="An exact destination nexus_id is required")
        try:
            return await asyncio.to_thread(self.client.call, operation, data, nexus)
        except DeliveryError as exc:
            code = (
                -32015
                if exc.reason == "unavailable"
                else -32011
                if exc.reason == "not-found"
                else -32602
            )
            raise MCPError(code=code, message=exc.detail) from None

    async def subscribe(self, ctx, params):
        return await self._invoke("event.subscribe", params)

    async def unsubscribe(self, ctx, params):
        return await self._invoke("event.unsubscribe", params)


async def event_capability(ctx, call_next):
    result = await call_next(ctx)
    # Capability sets are extensible. The SDK's typed model omits this draft
    # capability; its public post-handler middleware accepts the serialized wire
    # dictionary. Add only our supported capability after normal SDK checks.
    if ctx.method in {"initialize", "server/discover"}:
        result = {**result, "capabilities": {**result["capabilities"], "events": {}}}
    return result
