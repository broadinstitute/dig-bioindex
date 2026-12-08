def test_mcp_sdk_importable():
    from mcp.server.mcpserver import MCPServer
    from mcp.server.transport_security import TransportSecuritySettings
    assert MCPServer and TransportSecuritySettings
