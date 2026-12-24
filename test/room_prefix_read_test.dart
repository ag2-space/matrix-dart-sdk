// SPDX-FileCopyrightText: 2019-Present Famedly GmbH
//
// SPDX-License-Identifier: AGPL-3.0-or-later

@TestOn('vm')
library;

import 'dart:convert';
import 'dart:math';

import 'package:matrix/matrix.dart';
import 'package:matrix/src/database/sqflite_box.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart';
import 'package:test/test.dart';

/// Counts the reads a box sends to the database.
class _CountingDatabase implements Database {
  _CountingDatabase(this.inner);

  final Database inner;
  int queries = 0;

  @override
  Future<List<Map<String, Object?>>> query(
    String table, {
    bool? distinct,
    List<String>? columns,
    String? where,
    List<Object?>? whereArgs,
    String? groupBy,
    String? having,
    String? orderBy,
    int? limit,
    int? offset,
  }) {
    queries++;
    return inner.query(
      table,
      distinct: distinct,
      columns: columns,
      where: where,
      whereArgs: whereArgs,
      groupBy: groupBy,
      having: having,
      orderBy: orderBy,
      limit: limit,
      offset: offset,
    );
  }

  @override
  Future<int> insert(
    String table,
    Map<String, Object?> values, {
    String? nullColumnHack,
    ConflictAlgorithm? conflictAlgorithm,
  }) => inner.insert(
    table,
    values,
    nullColumnHack: nullColumnHack,
    conflictAlgorithm: conflictAlgorithm,
  );

  @override
  Future<int> delete(String table, {String? where, List<Object?>? whereArgs}) =>
      inner.delete(table, where: where, whereArgs: whereArgs);

  @override
  Batch batch() => inner.batch();

  @override
  Future<void> close() => inner.close();

  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}

/// Room ids chosen so that one is a prefix of, or sorts right next to, another.
const _roomIds = [
  '!a:x',
  '!a:x2',
  '!a:',
  '!a',
  '!a:x|evil',
  '!a:x}',
  '!a:x{',
  '!a:x~',
  '!a:x ',
  '!a:xż',
  '!a:xä',
  '!a:x%',
  '!a:x_',
  "!a:x'",
  '!A:x',
  '!b:x',
  'ä:x',
  '',
];

const _types = ['m.room.topic', 'space.ag2.presence', 'a|b', '', 'ignored'];
const _stateKeys = ['', '@u:x', '@u|v:x', '@agent:x'];

/// The keys the previous implementation selected for a room.
Iterable<String> _oldKeysForRoom(Iterable<String> allKeys, String roomId) =>
    allKeys.where((key) => TupleKey.fromString(key).parts.first == roomId);

/// The previous read: every key of the box, then one read per key.
Future<Map<String, Map>> _oldRead(Box<Map> box, String roomId) async {
  final values = <String, Map>{};
  for (final key in _oldKeysForRoom(await box.getAllKeys(), roomId)) {
    final value = await box.get(key);
    if (value != null) values[key] = value;
  }
  return values;
}

/// The new read, with the room check its callers apply to each returned key.
Future<Map<String, Map>> _newRead(Box<Map> box, String roomId) async {
  final values = await box.getAllWithKeyPrefix(TupleKey(roomId, '').toString());
  values.removeWhere(
    (key, _) => TupleKey.fromString(key).parts.first != roomId,
  );
  return values;
}

Future<Database> _openDatabase() => databaseFactoryFfi.openDatabase(
  inMemoryDatabasePath,
  options: OpenDatabaseOptions(singleInstance: false),
);

void main() {
  group('Box.getAllWithKeyPrefix', () {
    const boxName = 'states';
    late Database db;
    late BoxCollection collection;

    setUp(() async {
      db = await _openDatabase();
      collection = await BoxCollection.open('testbox', {
        boxName,
      }, sqfliteDatabase: db);
    });

    tearDown(() => db.close());

    Future<void> fill(Random random) async {
      final writer = collection.openBox<Map>(boxName);
      for (final roomId in _roomIds) {
        for (final type in _types) {
          for (final stateKey in _stateKeys) {
            if (random.nextInt(4) == 0) continue;
            final key = TupleKey(roomId, type, stateKey).toString();
            await writer.put(key, {'key': key, 'n': random.nextInt(1 << 20)});
          }
        }
      }
    }

    test('returns what the per-key read returned, for every room', () async {
      for (var seed = 0; seed < 5; seed++) {
        await collection.openBox<Map>(boxName).clear();
        await fill(Random(seed));
        for (final roomId in _roomIds) {
          final oldBox = collection.openBox<Map>(boxName);
          final newBox = collection.openBox<Map>(boxName);
          final expected = await _oldRead(oldBox, roomId);
          expect(
            await _newRead(newBox, roomId),
            expected,
            reason: 'seed $seed room "$roomId"',
          );
          // A second read is served the same rows again.
          expect(await _newRead(newBox, roomId), expected);
        }
      }
    });

    test('a room id never matches a room it is a prefix of', () async {
      final box = collection.openBox<Map>(boxName);
      await box.put('!a:x|m.room.topic|', {'room': '!a:x'});
      await box.put('!a:x2|m.room.topic|', {'room': '!a:x2'});
      await box.put('!a:x}|m.room.topic|', {'room': '!a:x}'});
      await box.put('!a:|m.room.topic|', {'room': '!a:'});

      final fresh = collection.openBox<Map>(boxName);
      expect(await fresh.getAllWithKeyPrefix('!a:x|'), {
        '!a:x|m.room.topic|': {'room': '!a:x'},
      });
      expect(await fresh.getAllWithKeyPrefix('!a:|'), {
        '!a:|m.room.topic|': {'room': '!a:'},
      });
      expect(await fresh.getAllWithKeyPrefix('!a|'), isEmpty);
    });

    test('sees the writes and deletes of an open transaction', () async {
      await fill(Random(7));
      const roomId = '!a:x';
      final box = collection.openBox<Map>(boxName);
      // The previous read only saw pending writes once the keys were loaded.
      final before = await _oldRead(box, roomId);
      expect(before, isNotEmpty);
      final deleted = before.keys.first;
      final changed = before.keys.last;

      await collection.transaction(() async {
        await box.delete(deleted);
        await box.put(changed, {'changed': true});
        await box.put('$roomId|new.type|', {'new': true});
        await box.put('!a:x2|new.type|', {'other room': true});

        final seen = await _newRead(box, roomId);
        expect(seen.containsKey(deleted), false);
        expect(seen[changed], {'changed': true});
        expect(seen['$roomId|new.type|'], {'new': true});
        expect(seen.containsKey('!a:x2|new.type|'), false);
        expect(seen, await _oldRead(box, roomId));
      });

      final fresh = collection.openBox<Map>(boxName);
      expect(await _newRead(fresh, roomId), await _newRead(box, roomId));
    });

    test('rejects a prefix it cannot turn into a key range', () async {
      final box = collection.openBox<Map>(boxName);
      expect(() => box.getAllWithKeyPrefix(''), throwsArgumentError);
      expect(() => box.getAllWithKeyPrefix('!aä'), throwsArgumentError);
    });

    test('is one indexed query, not one per key', () async {
      await fill(Random(1));
      const roomId = '!a:x';
      final counting = _CountingDatabase(db);
      final countingCollection = await BoxCollection.open('testbox', {
        boxName,
      }, sqfliteDatabase: counting);

      final expected = await _oldRead(
        countingCollection.openBox<Map>(boxName),
        roomId,
      );
      expect(expected.length, greaterThan(5));
      // The previous read: all keys once, then each of the room's keys.
      expect(counting.queries, 1 + expected.length);

      counting.queries = 0;
      final result = await _newRead(
        countingCollection.openBox<Map>(boxName),
        roomId,
      );
      expect(result, expected);
      expect(counting.queries, 1);

      final plan = await db.rawQuery(
        'EXPLAIN QUERY PLAN SELECT * FROM $boxName '
        'WHERE k >= ? AND k < ? ORDER BY k',
        ['$roomId|', '$roomId}'],
      );
      final details = plan.map((row) => row['detail'].toString()).join('\n');
      expect(details, contains('SEARCH'));
      expect(details, isNot(contains('SCAN')));
    });
  });

  group('Per-room database reads', () {
    const membersTable = 'box_room_members';
    const statesTable = 'box_non_preload_room_states';
    const skippedTypes = ['ignored'];
    late Database db;
    late _CountingDatabase counting;
    late MatrixSdkDatabase database;
    late Client client;

    Future<MatrixSdkDatabase> openSdkDatabase() => MatrixSdkDatabase.init(
      'prefix_test',
      database: counting,
      sqfliteFactory: databaseFactoryFfi,
    );

    setUp(() async {
      db = await _openDatabase();
      counting = _CountingDatabase(db);
      database = await openSdkDatabase();
      client = Client('testclient', database: database);

      final random = Random(3);
      var n = 0;
      await database.transaction(() async {
        for (final roomId in _roomIds) {
          for (final type in [..._types, EventTypes.RoomMember]) {
            for (final stateKey in _stateKeys) {
              if (random.nextInt(4) == 0) continue;
              await database.storeEventUpdate(
                roomId,
                MatrixEvent(
                  type: type,
                  content: {'n': n},
                  senderId: '@u:x',
                  eventId: '\$event${n++}',
                  originServerTs: DateTime.fromMillisecondsSinceEpoch(n),
                  stateKey: stateKey,
                ),
                EventUpdateType.state,
                client,
              );
            }
          }
        }
      });
    });

    tearDown(() => db.close());

    /// The events the previous implementation returned, from the raw table.
    Future<Set<Object?>> oldEvents(
      String table,
      String roomId, {
      List<String> skipTypes = const [],
    }) async {
      final rows = await db.query(table);
      return rows
          .where((row) {
            final parts = TupleKey.fromString(row['k'] as String).parts;
            return parts.first == roomId && !skipTypes.contains(parts[1]);
          })
          .map((row) => jsonDecode(row['v'] as String)['content']['n'])
          .toSet();
    }

    test('getUsers and getUnimportantRoomEventStatesForRoom return the '
        'same events as the per-key read', () async {
      // Once with the cache the writes filled and once with an empty one.
      for (final sdkDatabase in [database, await openSdkDatabase()]) {
        for (final roomId in _roomIds) {
          final room = Room(id: roomId, client: client);

          final users = await sdkDatabase.getUsers(room);
          expect(
            users.map((user) => user.content['n']).toSet(),
            await oldEvents(membersTable, roomId),
            reason: 'members of "$roomId"',
          );
          expect(users.every((user) => user.room.id == roomId), true);

          final states = await sdkDatabase.getUnimportantRoomEventStatesForRoom(
            skippedTypes,
            room,
          );
          expect(
            states.map((state) => state.content['n']).toSet(),
            await oldEvents(statesTable, roomId, skipTypes: skippedTypes),
            reason: 'states of "$roomId"',
          );
        }
      }
    });

    test('each read is one query on a cold cache', () async {
      final cold = await openSdkDatabase();
      final room = Room(id: '!a:x', client: client);

      counting.queries = 0;
      expect(await cold.getUsers(room), isNotEmpty);
      expect(counting.queries, 1);

      counting.queries = 0;
      expect(
        await cold.getUnimportantRoomEventStatesForRoom(skippedTypes, room),
        isNotEmpty,
      );
      expect(counting.queries, 1);
    });
  });
}
