extension StreamProxyX<T> on Stream<T> {
  Stream<T> proxy(Stream<R> Function<R>(Stream<R> stream) proxyFn) {
    return proxyFn(this);
  }
}

extension FutureProxyX<T> on Future<T> {
  Future<T> proxy(Future<R> Function<R>(Future<R> future) proxyFn) {
    return proxyFn(this);
  }
}
