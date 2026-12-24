// SPDX-FileCopyrightText: 2019-Present Famedly GmbH
//
// SPDX-License-Identifier: AGPL-3.0-or-later

@TestOn('vm')
library;

import 'package:matrix/matrix.dart';
import 'package:matrix/src/database/sqflite_box.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart';
import 'package:test/test.dart';

import 'fake_database.dart';

void main() {
  group('Box with a bounded quick access cache', () {
    const boxName = 'events';
    const cacheSize = 5;
    late Database db;
    late BoxCollection collection;
    late Box<Map> box;

    setUp(() async {
      db = await databaseFactoryFfi.openDatabase(
        inMemoryDatabasePath,
        options: OpenDatabaseOptions(singleInstance: false),
      );
      collection = await BoxCollection.open('testbox', {
        boxName,
      }, sqfliteDatabase: db);
      box = collection.openBox<Map>(boxName, quickAccessCacheSize: cacheSize);
    });

    tearDown(() => db.close());

    Future<bool> stored(String key) async =>
        (await db.query(boxName, where: 'k = ?', whereArgs: [key])).isNotEmpty;

    /// Replaces a row behind the box's back: only an uncached read sees it.
    Future<void> overwriteInDatabase(String key) => db.update(
      boxName,
      {'v': '{"from":"database"}'},
      where: 'k = ?',
      whereArgs: [key],
    );

    test('an unbounded box keeps every entry', () async {
      final unbounded = collection.openBox<Map>(boxName);
      for (var i = 0; i < 50; i++) {
        await unbounded.put('k$i', {'i': i});
      }
      expect(unbounded.quickAccessCacheLength, 50);
    });

    test(
      'never holds more than its size and still returns every value',
      () async {
        for (var i = 0; i < 50; i++) {
          await box.put('k$i', {'i': i});
          expect(box.quickAccessCacheLength, lessThanOrEqualTo(cacheSize));
        }
        for (var i = 0; i < 50; i++) {
          expect(await box.get('k$i'), {'i': i});
          expect(box.quickAccessCacheLength, lessThanOrEqualTo(cacheSize));
        }
        expect(await box.get('missing'), null);
        expect(
          await box.getAll([for (var i = 0; i < 50; i++) 'k$i', 'missing']),
          [
            for (var i = 0; i < 50; i++) {'i': i},
            null,
          ],
        );
        expect(box.quickAccessCacheLength, lessThanOrEqualTo(cacheSize));
      },
    );

    test('drops the least recently used entry first', () async {
      for (var i = 0; i < cacheSize; i++) {
        await box.put('k$i', {'i': i});
      }
      // Reading k0 makes k1 the oldest entry.
      expect(await box.get('k0'), {'i': 0});
      await box.put('new', {'new': true});

      await overwriteInDatabase('k0');
      await overwriteInDatabase('k1');
      expect(await box.get('k0'), {'i': 0});
      expect(await box.get('k1'), {'from': 'database'});
    });

    test('getAll from memory also counts as a use', () async {
      for (var i = 0; i < cacheSize; i++) {
        await box.put('k$i', {'i': i});
      }
      expect(await box.getAll(['k0', 'k1']), [
        {'i': 0},
        {'i': 1},
      ]);
      await box.put('new', {'new': true});

      await overwriteInDatabase('k0');
      await overwriteInDatabase('k2');
      expect(await box.get('k0'), {'i': 0});
      expect(await box.get('k2'), {'from': 'database'});
    });

    test('a deleted key reads as null after its entry was dropped', () async {
      await box.put('gone', {'gone': true});
      await box.delete('gone');
      for (var i = 0; i < 20; i++) {
        await box.put('k$i', {'i': i});
      }
      expect(await box.get('gone'), null);
      expect(await box.getAll(['gone', 'k0']), [
        null,
        {'i': 0},
      ]);
    });

    test('keeps the writes of an open transaction until it commits', () async {
      await box.put('old', {'old': true});
      await box.put('deleted', {'deleted': false});

      await collection.transaction(() async {
        await box.put('old', {'old': false});
        await box.delete('deleted');
        for (var i = 0; i < 20; i++) {
          await box.put('k$i', {'i': i});
        }
        // None of this is in the database yet, so none of it may be dropped.
        expect(await stored('k0'), false);
        expect(await box.get('old'), {'old': false});
        expect(await box.get('deleted'), null);
        for (var i = 0; i < 20; i++) {
          expect(await box.get('k$i'), {'i': i});
        }
        expect(box.quickAccessCacheLength, 22);
      });

      expect(box.quickAccessCacheLength, cacheSize);
      expect(await stored('k0'), true);
      expect(await box.get('old'), {'old': false});
      expect(await box.get('deleted'), null);
      for (var i = 0; i < 20; i++) {
        expect(await box.get('k$i'), {'i': i});
      }
    });

    test('a nested transaction does not release the outer one', () async {
      await collection.transaction(() async {
        await box.put('outer', {'outer': true});
        await collection.transaction(() async {
          for (var i = 0; i < 20; i++) {
            await box.put('k$i', {'i': i});
          }
        });
        expect(await stored('k0'), true);
        expect(await stored('outer'), false);
        expect(await box.get('outer'), {'outer': true});
      });
      expect(await stored('outer'), true);
      expect(box.quickAccessCacheLength, cacheSize);
    });

    test('a failed transaction releases its entries', () async {
      await expectLater(
        collection.transaction(() async {
          for (var i = 0; i < 20; i++) {
            await box.put('k$i', {'i': i});
          }
          throw StateError('fail');
        }),
        throwsStateError,
      );
      expect(box.quickAccessCacheLength, cacheSize);
    });

    test('clearing the cache forgets open writes', () async {
      await collection.transaction(() async {
        for (var i = 0; i < 20; i++) {
          await box.put('k$i', {'i': i});
        }
        box.clearQuickAccessCache();
        expect(box.quickAccessCacheLength, 0);
      });
      expect(await box.get('k0'), {'i': 0});
    });
  });

  group('Events of the database', () {
    test('are bounded in memory and read back from the store', () async {
      final database = await getMatrixSdkDatabase();
      final client = Client('testclient', database: database);
      const roomId = '!room:example.com';
      final room = Room(id: roomId, client: client);
      const count = MatrixSdkDatabase.eventsQuickAccessCacheSize + 150;

      for (var start = 0; start < count; start += 500) {
        await database.transaction(() async {
          for (var i = start; i < count && i < start + 500; i++) {
            await database.storeEventUpdate(
              roomId,
              MatrixEvent(
                type: EventTypes.Message,
                content: {'body': '$i', 'msgtype': 'm.text'},
                senderId: '@u:example.com',
                eventId: '\$event$i',
                originServerTs: DateTime.fromMillisecondsSinceEpoch(i),
              ),
              EventUpdateType.timeline,
              client,
            );
          }
          // Stored in this transaction, not yet in the database.
          expect(
            (await database.getEventById('\$event$start', room))?.body,
            '$start',
          );
        });
      }

      final events = await database.getEventList(room);
      expect(events.length, count);
      expect(events.first.eventId, '\$event${count - 1}');
      expect(events.last.eventId, '\$event0');
      for (final i in [0, 1, count ~/ 2, count - 1]) {
        expect((await database.getEventById('\$event$i', room))?.body, '$i');
      }
      expect(await database.getEventById('\$unknown', room), null);

      final page = await database.getEventList(room, start: 100, limit: 30);
      expect(page.map((event) => event.body), [
        for (var i = count - 101; i > count - 131; i--) '$i',
      ]);
    });
  });
}
