namespace UmaDb.Client.Messages;

/// <summary>
/// Information about the connected UmaDB server.
/// </summary>
/// <param name="Version">Server release version, e.g. "0.8.7".</param>
/// <param name="ProtocolVersion">Monotonically increasing wire protocol version (1 = 0.7.x, 2 = 0.8.1+).</param>
public record UmaServerInfo(string Version, int ProtocolVersion);
