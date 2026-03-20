import 'dart:async';

import 'package:stream_idle_proxy/stream_idle_proxy.dart';

/// Real-world pattern: a proxy layer that wraps a service and auto-disposes
/// when all clients disconnect.
///
/// This mirrors how IdleProxer is typically used in gRPC services —
/// each session gets a proxy layer that cleans up after idle timeout.
class SessionProxyLayer {
  final String sessionId;
  late final IdleProxer idleProxer;

  static final _sessions = <String, SessionProxyLayer>{};

  /// Find-or-create a session proxy layer.
  static SessionProxyLayer find(String sessionId) {
    return _sessions[sessionId] ??= SessionProxyLayer._(sessionId);
  }

  SessionProxyLayer._(this.sessionId) {
    idleProxer = IdleProxer(
      globalIdentifier: sessionId,
      idleTimeout: const Duration(seconds: 5),
      onIdle: () => print('[$sessionId] session started'),
      onTimeout: () => print('[$sessionId] timeout — checking connections'),
      onDispose: () {
        print('[$sessionId] disposing session');
        _sessions.remove(sessionId);
      },
    );
  }

  /// Proxy a data stream — use the extension for fluent chaining.
  Stream<String> dataStream() {
    return _generateData().proxy(idleProxer.proxy);
  }

  /// Proxy a request/response — use the extension for fluent chaining.
  Future<String> fetchData(String query) {
    return _doFetch(query).proxy(idleProxer.proxyFuture);
  }

  Stream<String> _generateData() async* {
    for (var i = 0; i < 3; i++) {
      await Future<void>.delayed(const Duration(milliseconds: 500));
      yield 'data-$i';
    }
  }

  Future<String> _doFetch(String query) async {
    await Future<void>.delayed(const Duration(milliseconds: 200));
    return 'result for "$query"';
  }
}

void main() async {
  final session = SessionProxyLayer.find('session-42');

  // Multiple concurrent proxied operations
  final streamFuture = session.dataStream().forEach((d) => print('  stream: $d'));
  final fetchResult = session.fetchData('hello');

  await Future.wait([streamFuture, fetchResult.then((r) => print('  fetch: $r'))]);

  print('\nAll operations done. Waiting for idle disposal...');
  await Future<void>.delayed(const Duration(seconds: 7));
  print('Sessions remaining: ${SessionProxyLayer._sessions.keys.toList()}');
}
