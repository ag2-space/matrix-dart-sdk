// SPDX-FileCopyrightText: 2019-Present Famedly GmbH
//
// SPDX-License-Identifier: AGPL-3.0-or-later

import 'dart:async';

import 'package:matrix/matrix.dart';
import 'package:test/test.dart';

import 'fake_database.dart';

const _roomId = '!room:example.com';
const _presenceType = 'com.example.presence';
const _agentKey = 'agent:example.com';

var _ts = 0;

Map<String, Object?> _event(
  String id,
  String type, {
  String? stateKey,
  Map<String, Object?> content = const {},
}) => {
  'event_id': id,
  'type': type,
  'sender': '@other:example.com',
  'origin_server_ts': ++_ts,
  'content': content,
  'state_key': ?stateKey,
};

Map<String, Object?> _message(String id) =>
    _event(id, EventTypes.Message, content: {'msgtype': 'm.text', 'body': id});

Map<String, Object?> _presence(String id, String state) =>
    _event(id, _presenceType, stateKey: _agentKey, content: {'state': state});

SyncUpdate _sync(
  List<Map<String, Object?>> timeline, {
  required String prevBatch,
  bool limited = false,
  int notifications = 0,
}) => SyncUpdate.fromJson({
  'next_batch': 'next_$prevBatch',
  'rooms': {
    'join': {
      _roomId: {
        'timeline': {
          'events': timeline,
          'limited': limited,
          'prev_batch': prevBatch,
        },
        'unread_notifications': {
          'notification_count': notifications,
          'highlight_count': 0,
        },
      },
    },
  },
});

/// One client with everything a sync is observed through.
class _Probe {
  _Probe(this.client) {
    _subs = [
      client.onTimelineEvent.stream.listen(
        (e) => timelineStream.add(e.eventId),
      ),
      client.onHistoryEvent.stream.listen((e) => historyStream.add(e.eventId)),
      client.onNotification.stream.listen((e) => notified.add(e.eventId)),
      client.onRoomState.stream
          .where((update) => update.state.type == _presenceType)
          .listen((update) => stateStream.add(update.state.content['state'])),
    ];
  }

  final Client client;
  final timelineStream = <String>[];
  final historyStream = <String>[];
  final notified = <String>[];
  final stateStream = <Object?>[];
  late final List<StreamSubscription> _subs;

  Room get room => client.getRoomById(_roomId)!;

  Future<List<String>> storedIds() async => (await client.database.getEventList(
    room,
  )).map((event) => event.eventId).toList();

  Future<Object?> storedPresence() async {
    final states = await client.database.getUnimportantRoomEventStatesForRoom(
      client.importantStateEvents.toList(),
      room,
    );
    return states
        .where((state) => state.type == _presenceType)
        .map((state) => state.content['state'])
        .singleOrNull;
  }

  Future<void> dispose() async {
    for (final sub in _subs) {
      await sub.cancel();
    }
    await client.dispose(closeDatabase: true);
  }
}

Future<_Probe> _probe({Set<String> stateOnlyEventTypes = const {}}) async {
  final client = Client(
    'testclient',
    httpClient: FakeMatrixApi(),
    database: await getDatabase(),
    stateOnlyEventTypes: stateOnlyEventTypes,
  );
  FakeMatrixApi.client = client;
  await client.checkHomeserver(
    Uri.parse('https://fakeServer.notExisting'),
    checkWellKnown: false,
  );
  await client.init(
    newToken: 'abcd',
    newUserID: '@test:fakeServer.notExisting',
    newHomeserver: client.homeserver,
    newDeviceName: 'Text Matrix Client',
    newDeviceID: 'GHTYAJCE',
  );
  await Future.delayed(Duration(milliseconds: 10));
  await client.abortSync();
  await client.handleSync(_sync([_message(r'$m1')], prevBatch: 't1'));
  return _Probe(client);
}

List<String> _withoutPresence(List<String> ids) =>
    ids.where((id) => !id.startsWith(r'$p')).toList();

void main() {
  group('Client.stateOnlyEventTypes', () {
    Logs().level = Level.error;
    late _Probe plain;
    late _Probe stateOnly;

    setUp(() async {
      _ts = 0;
      plain = await _probe();
      stateOnly = await _probe(stateOnlyEventTypes: {_presenceType});
    });

    tearDown(() async {
      await plain.dispose();
      await stateOnly.dispose();
    });

    Future<void> syncBoth(
      SyncUpdate Function() sync, {
      Direction? direction,
    }) async {
      for (final probe in [plain, stateOnly]) {
        final ts = _ts;
        await probe.client.handleSync(sync(), direction: direction);
        if (probe == plain) _ts = ts;
      }
      await Future.delayed(Duration.zero);
    }

    SyncUpdate mixed() => _sync(
      [
        _presence(r'$p1', 'working'),
        _message(r'$m2'),
        _event(r'$topic', EventTypes.RoomTopic, stateKey: '', content: {}),
        _presence(r'$p2', 'available'),
      ],
      prevBatch: 't2',
      notifications: 1,
    );

    test('is empty by default', () {
      expect(plain.client.stateOnlyEventTypes, isEmpty);
    });

    test('updates the stored state and keeps the events out of the stored '
        'timeline', () async {
      await syncBoth(mixed);

      expect(await plain.storedPresence(), 'available');
      expect(await stateOnly.storedPresence(), 'available');

      expect(await plain.storedIds(), [
        r'$p2',
        r'$topic',
        r'$m2',
        r'$p1',
        r'$m1',
      ]);
      expect(
        await stateOnly.storedIds(),
        _withoutPresence(await plain.storedIds()),
      );
      expect(
        await stateOnly.client.database.getEventById(r'$p2', stateOnly.room),
        null,
      );
    });

    test('leaves the last event, the unread count, the pagination token and '
        'the other events as they were', () async {
      await syncBoth(mixed);

      for (final probe in [plain, stateOnly]) {
        expect(probe.room.lastEvent?.eventId, r'$m2');
        expect(probe.room.notificationCount, 1);
        // Only a limited timeline moves the room's pagination token.
        expect(probe.room.prev_batch, 't1');
      }
      expect(plain.timelineStream, [r'$p1', r'$m2', r'$topic', r'$p2']);
      expect(stateOnly.timelineStream, [r'$m2', r'$topic']);
      expect(stateOnly.notified, plain.notified);
      expect(stateOnly.stateStream, plain.stateStream);
    });

    test('updates the loaded room state exactly as before', () async {
      await plain.room.postLoad();
      await stateOnly.room.postLoad();
      await syncBoth(mixed);

      for (final probe in [plain, stateOnly]) {
        expect(
          probe.room.getState(_presenceType, _agentKey)?.content['state'],
          'available',
        );
        expect(probe.stateStream, ['working', 'available']);
      }
    });

    test('does not insert the events into an open timeline', () async {
      final plainTimeline = await plain.room.getTimeline();
      final stateOnlyTimeline = await stateOnly.room.getTimeline();
      await syncBoth(mixed);

      List<String> ids(Timeline timeline) =>
          timeline.events.map((event) => event.eventId).toList();
      expect(ids(plainTimeline), [r'$p2', r'$topic', r'$m2', r'$p1', r'$m1']);
      expect(ids(stateOnlyTimeline), _withoutPresence(ids(plainTimeline)));
      plainTimeline.cancelSubscriptions();
      stateOnlyTimeline.cancelSubscriptions();
    });

    test('a limited sync still resets the timeline', () async {
      await syncBoth(mixed);
      await syncBoth(
        () => _sync(
          [_presence(r'$p3', 'working'), _message(r'$m3')],
          prevBatch: 't3',
          limited: true,
        ),
      );

      expect(await plain.storedIds(), [r'$m3', r'$p3']);
      expect(await stateOnly.storedIds(), [r'$m3']);
      for (final probe in [plain, stateOnly]) {
        expect(probe.room.lastEvent?.eventId, r'$m3');
        expect(probe.room.prev_batch, 't3');
        expect(await probe.storedPresence(), 'working');
      }
    });

    test('a limited sync with nothing else behaves as before', () async {
      await syncBoth(
        () => _sync(
          [_presence(r'$p4', 'offline')],
          prevBatch: 't4',
          limited: true,
        ),
      );

      expect(await plain.storedIds(), [r'$p4']);
      expect(await stateOnly.storedIds(), isEmpty);
      for (final probe in [plain, stateOnly]) {
        expect(probe.room.lastEvent?.type, EventTypes.refreshingLastEvent);
        expect(probe.room.prev_batch, 't4');
        expect(await probe.storedPresence(), 'offline');
      }
    });

    test('events from the history are stored as before', () async {
      await syncBoth(
        () => _sync([
          _message(r'$m0'),
          _presence(r'$p0', 'old'),
        ], prevBatch: 't0'),
        direction: Direction.b,
      );

      for (final probe in [plain, stateOnly]) {
        expect(await probe.storedIds(), [r'$m1', r'$m0', r'$p0']);
        expect(probe.historyStream, [r'$m0', r'$p0']);
        expect(probe.timelineStream, isEmpty);
        expect(await probe.storedPresence(), null);
      }
    });

    test(
      'an event of the type without a state key stays a timeline event',
      () async {
        await syncBoth(
          () => _sync([_event(r'$x', _presenceType)], prevBatch: 't5'),
        );

        for (final probe in [plain, stateOnly]) {
          expect(await probe.storedIds(), [r'$x', r'$m1']);
          expect(probe.timelineStream, [r'$x']);
          expect(await probe.storedPresence(), null);
        }
      },
    );
  });
}
