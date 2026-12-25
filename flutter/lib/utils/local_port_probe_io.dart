import 'dart:io';

/// Checks whether a TCP port can be bound on the local loopback interface.
Future<bool> isLocalTcpPortFree(int port) async {
  try {
    final socket = await ServerSocket.bind(InternetAddress.loopbackIPv4, port);
    await socket.close();
    return true;
  } catch (_) {
    return false;
  }
}
