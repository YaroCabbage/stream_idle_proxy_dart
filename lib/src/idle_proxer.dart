import 'dart:async';

class IdleProxer {
  final void Function() onIdle;
  final void Function() onDispose;
  final void Function() onTimeout;
  final String? globalIdentifier;
  final Duration idleTimeout;
  final void Function(String message, {StackTrace? stackTrace})? log;

  IdleProxer({
    required this.onIdle,
    required this.onDispose,
    required this.onTimeout,
    this.globalIdentifier,
    this.idleTimeout = const Duration(seconds: 10),
    this.log,
  }) {
    listenIdle();
  }

  int _idCounter = 0;

  final _activeConnections = <String>[];
  final _controller = StreamController<List<String>>.broadcast();
  StreamSubscription<List<String>>? _idleSubscription;

  void listenIdle() {
    onIdle();
    _idleSubscription = _controller.stream.timeout(idleTimeout, onTimeout: (events) {
      onTimeout();
      final collection = _activeConnections;
      log?.call('$IdleProxer $globalIdentifier $collection');
      if (collection.isEmpty) {
        dispose();
      }
    }).listen(null);
  }

  void dispose() {
    onDispose();
    _controller.close();
    _idleSubscription?.cancel();
  }

  Stream<T> proxy<T>(Stream<T> stream, {String? identifier}) {
    final cached = StackTrace.current;
    final thisId = '${_idCounter++}';

    final id = identifier ?? globalIdentifier;
    log?.call('proxy $thisId - $id', stackTrace: cached);

    return _doOnStream(
      stream,
      onListen: () {
        log?.call('Start listen [$thisId]', stackTrace: cached);
        _activeConnections.add(thisId);
        _controller.add(_activeConnections);
      },
      onCancel: () {
        log?.call('Remove listen [$thisId]', stackTrace: cached);
        _activeConnections.remove(thisId);
        _controller.add(_activeConnections);
      },
    );
  }

  Future<T> proxyFuture<T>(Future<T> future, {String? identifier}) {
    final cached = StackTrace.current;
    final thisId = '${_idCounter++}';

    final id = identifier ?? globalIdentifier;
    log?.call('proxy future $thisId - $id', stackTrace: cached);
    _activeConnections.add(thisId);
    _controller.add(_activeConnections);
    log?.call('Start listen future [$thisId]', stackTrace: cached);
    return future.whenComplete(() {
      _activeConnections.remove(thisId);
      _controller.add(_activeConnections);
      log?.call('Remove listen future [$thisId]', stackTrace: cached);
    });
  }
}

Stream<T> _doOnStream<T>(
  Stream<T> source, {
  required void Function() onListen,
  required void Function() onCancel,
}) {
  if (source.isBroadcast) {
    late StreamController<T> controller;
    late StreamSubscription<T> subscription;
    controller = StreamController<T>.broadcast(
      onListen: () {
        onListen();
        subscription = source.listen(
          controller.add,
          onError: controller.addError,
          onDone: controller.close,
        );
      },
      onCancel: () {
        onCancel();
        subscription.cancel();
      },
    );
    return controller.stream;
  }

  late StreamController<T> controller;
  late StreamSubscription<T> subscription;
  controller = StreamController<T>(
    onListen: () {
      onListen();
      subscription = source.listen(
        controller.add,
        onError: controller.addError,
        onDone: controller.close,
      );
    },
    onPause: () => subscription.pause(),
    onResume: () => subscription.resume(),
    onCancel: () {
      onCancel();
      return subscription.cancel();
    },
  );
  return controller.stream;
}
