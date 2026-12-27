import 'package:flutter/services.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:pusher_client/pusher_client.dart';

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();
  MethodChannel channel =
      const MethodChannel('com.github.chinloyal/pusher_client');
  group('PusherClient Test | ', () {
    setUp(() {
      channel.setMockMethodCallHandler((call) {
        switch (call.method) {
          case 'init':
            return null;
          case 'connect':
            return null;
          default:
            throw UnimplementedError();
        }
      });
    });

    test('Pusher client returns a singleton', () {
      var pusher1 = PusherClient('key', PusherOptions());
      var pusher2 = PusherClient('key', PusherOptions());

      expect(pusher1.hashCode, pusher2.hashCode);
    });

    // test()
  });

  group('Channel authorization | ', () {
    const stream = EventChannel('com.github.chinloyal/pusher_client_stream');
    final messenger =
        TestDefaultBinaryMessengerBinding.instance.defaultBinaryMessenger;
    final calls = <MethodCall>[];

    setUp(() {
      calls.clear();
      messenger.setMockMethodCallHandler(channel, (call) async {
        calls.add(call);
        return null;
      });
      messenger.setMockStreamHandler(
        stream,
        MockStreamHandler.inline(onListen: (_, __) {}),
      );
    });

    test('setAuthHeaders sends the headers to the platform', () async {
      final pusher = PusherClient('key', PusherOptions(), autoConnect: false);

      await pusher.setAuthHeaders({'Authorization': 'Bearer new'});

      expect(calls.last.method, 'setAuthHeaders');
      expect(calls.last.arguments, {'Authorization': 'Bearer new'});
    });
  });
}
