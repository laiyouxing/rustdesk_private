/// Web/non-dart:io fallback: cannot probe local ports, let the caller try.
Future<bool> isLocalTcpPortFree(int port) async {
  return true;
}
