# FoldedSpace

The ChatGPT plugin is FoldedSpace. Its MCP server is `folded-space`; the product, Python package and CLI are `folded`.

This bundle points to the local development server at `http://127.0.0.1:47437/mcp`. Export a fresh bundle for your own HTTPS server with `folded plugin --output ./FoldedSpace --url https://your-server.example`. Export creates files; it does not deploy a server, install the plugin or change account connections.

Hosted ChatGPT access requires a reachable HTTPS deployment and a separately authorized plugin connection. Keep native worker permissions unchanged. The service uses the trusted-system model without caller credentials or message signing; ordinary HTTPS transport still applies.

Select a destination NexusID for each messaging operation. Create a coordinator and retain its returned endpoint ID for that nexus. Prepare a message once, retain the complete envelope and submit those exact bytes on every retry. A deliberate second send gets a new preparation. Read the coordinator's own inbox, then acknowledge each retrieved hash separately. Delivery evidence says that a message reached its recipient; it does not report whether requested work completed.

After upgrading the server to a release that adds or updates MCP tools (such as storage reporting, retention controls, or binary attachments), refresh or reconnect the plugin/client tool catalog so long-lived clients see the updated tool schemas.
