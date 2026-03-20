import 'dart:async';

import 'package:stream_idle_proxy/stream_idle_proxy.dart';

/// Basic usage: auto-dispose a resource when all streams/futures complete
/// and no new activity arrives within the idle timeout.
void main() async {
  // 1. Create an IdleProxer that manages the lifecycle of some resource.
  //    - onIdle:    called immediately on construction (resource is idle).
  //    - onTimeout: called every time the idle timeout fires.
  //    - onDispose: called once when timeout fires AND there are no active connections.
  final proxer = IdleProxer(
    globalIdentifier: 'my-session',
    idleTimeout: const Duration(seconds: 3),
    onIdle: () => print('[idle] session created, waiting for connections...'),
    onTimeout: () => print('[timeout] idle timeout fired, checking connections...'),
    onDispose: () => print('[dispose] no connections left — cleaning up resources'),
    log: (message, {stackTrace}) => print('[log] $message'),
  );

  // 2. Proxy a stream — the proxer tracks listen/cancel as active connections.
  final source = Stream<int>.periodic(const Duration(seconds: 1), (i) => i).take(3);
  final proxied = proxer.proxy(source);

  // Using the extension method (equivalent):
  //   final proxied = source.proxy(proxer.proxy);

  print('\n--- Listening to proxied stream ---');
  await proxied.forEach((value) => print('  received: $value'));
  print('--- Stream done ---\n');

  // 3. Proxy a future.
  final future = Future.delayed(const Duration(seconds: 1), () => 'hello');
  final proxiedFuture = proxer.proxyFuture(future);

  // Using the extension method (equivalent):
  //   final proxiedFuture = future.proxy(proxer.proxyFuture);

  final result = await proxiedFuture;
  print('Future result: $result\n');

  // 4. After all proxied streams/futures complete and the idle timeout elapses,
  //    onDispose is called automatically. Wait a bit to see it happen.
  print('Waiting for idle timeout to trigger dispose...');
  await Future<void>.delayed(const Duration(seconds: 5));
}
