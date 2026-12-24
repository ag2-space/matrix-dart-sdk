// SPDX-FileCopyrightText: 2019-Present Famedly GmbH
//
// SPDX-License-Identifier: AGPL-3.0-or-later

import 'dart:async';
import 'dart:convert';

import 'package:matrix/src/database/zone_transaction_mixin.dart';
import 'package:meta/meta.dart';
import 'package:sqflite_common/sqflite.dart';

/// Key-Value store abstraction over Sqflite so that the sdk database can use
/// a single interface for all platforms. API is inspired by Hive.
class BoxCollection with ZoneTransactionMixin {
  final Database _db;
  final Set<String> boxNames;
  final String name;

  BoxCollection(this._db, this.boxNames, this.name);

  static Future<BoxCollection> open(
    String name,
    Set<String> boxNames, {
    Object? sqfliteDatabase,
    DatabaseFactory? sqfliteFactory,
    dynamic idbFactory,
    int version = 1,
  }) async {
    if (sqfliteDatabase is! Database) {
      throw ('You must provide a Database `sqfliteDatabase` for use on native.');
    }
    final batch = sqfliteDatabase.batch();
    for (final name in boxNames) {
      batch.execute(
        'CREATE TABLE IF NOT EXISTS $name (k TEXT PRIMARY KEY NOT NULL, v TEXT)',
      );
      batch.execute('CREATE INDEX IF NOT EXISTS k_index ON $name (k)');
    }
    await batch.commit(noResult: true);
    return BoxCollection(sqfliteDatabase, boxNames, name);
  }

  /// With [quickAccessCacheSize] the box keeps at most that many entries in
  /// memory, dropping the least recently used ones first.
  Box<V> openBox<V>(String name, {int? quickAccessCacheSize}) {
    if (!boxNames.contains(name)) {
      throw ('Box with name $name is not in the known box names of this collection.');
    }
    return Box<V>(name, this, quickAccessCacheSize: quickAccessCacheSize);
  }

  Batch? _activeBatch;

  /// Boxes holding writes of a batch that is not committed yet.
  final Set<Box> _boxesWithUncommittedWrites = {};

  Future<void> transaction(
    Future<void> Function() action, {
    List<String>? boxNames,
    bool readOnly = false,
  }) => zoneTransaction(() async {
    final batch = _db.batch();
    _activeBatch = batch;
    try {
      await action();
      _activeBatch = null;
      await batch.commit(noResult: true);
    } finally {
      for (final box in _boxesWithUncommittedWrites.toList()) {
        box._batchDone(batch);
      }
    }
  });

  Future<void> clear() => transaction(() async {
    for (final name in boxNames) {
      await _db.delete(name);
    }
  });

  Future<void> close() => zoneTransaction(_db.close);

  @Deprecated('use collection.deleteDatabase now')
  static Future<void> delete(String path, [dynamic factory]) =>
      (factory ?? databaseFactory).deleteDatabase(path);

  Future<void> deleteDatabase(String path, [dynamic factory]) async {
    await close();
    await (factory ?? databaseFactory).deleteDatabase(path);
  }
}

class Box<V> {
  final String name;
  final BoxCollection boxCollection;

  /// Insertion ordered, least recently used entry first when the box is capped.
  final Map<String, V?> _quickAccessCache = {};

  /// Upper bound for [_quickAccessCache], or null for no bound.
  final int? quickAccessCacheSize;

  /// Keys written in a batch that is not committed yet. The database does not
  /// have these values, so they must stay in [_quickAccessCache].
  final Map<String, Batch> _uncommittedWrites = {};

  /// _quickAccessCachedKeys is only used to make sure that if you fetch all keys from a
  /// box, you do not need to have an expensive read operation twice. There is
  /// no other usage for this at the moment. So the cache is never partial.
  /// Once the keys are cached, they need to be updated when changed in put and
  /// delete* so that the cache does not become outdated.
  Set<String>? _quickAccessCachedKeys;

  static const Set<Type> allowedValueTypes = {
    List<dynamic>,
    Map<dynamic, dynamic>,
    String,
    int,
    double,
    bool,
  };

  Box(this.name, this.boxCollection, {this.quickAccessCacheSize}) {
    if (!allowedValueTypes.any((type) => V == type)) {
      throw Exception(
        'Illegal value type for Box: "$V". Must be one of $allowedValueTypes',
      );
    }
  }

  /// Number of entries currently held in memory.
  @visibleForTesting
  int get quickAccessCacheLength => _quickAccessCache.length;

  void _cache(String key, V? value, [Batch? batch]) {
    if (quickAccessCacheSize == null) {
      _quickAccessCache[key] = value;
      return;
    }
    // Re-insert so that the entry becomes the most recently used one.
    _quickAccessCache.remove(key);
    _quickAccessCache[key] = value;
    if (batch != null) {
      _uncommittedWrites[key] = batch;
      boxCollection._boxesWithUncommittedWrites.add(this);
    }
    _evict();
  }

  void _evict() {
    final maxSize = quickAccessCacheSize;
    if (maxSize == null) return;
    while (_quickAccessCache.length > maxSize) {
      final oldest = _quickAccessCache.keys.first;
      // Entries behind an uncommitted one wait until its batch is done.
      if (_uncommittedWrites.containsKey(oldest)) return;
      _quickAccessCache.remove(oldest);
    }
  }

  void _batchDone(Batch batch) {
    _uncommittedWrites.removeWhere((_, writtenIn) => writtenIn == batch);
    if (_uncommittedWrites.isEmpty) {
      boxCollection._boxesWithUncommittedWrites.remove(this);
    }
    _evict();
  }

  String? _toString(V? value) {
    if (value == null) return null;
    switch (V) {
      case const (List<dynamic>):
      case const (Map<dynamic, dynamic>):
        return jsonEncode(value);
      case const (String):
      case const (int):
      case const (double):
      case const (bool):
      default:
        return value.toString();
    }
  }

  V? _fromString(Object? value) {
    if (value == null) return null;
    if (value is! String) {
      throw Exception(
        'Wrong database type! Expected String but got one of type ${value.runtimeType}',
      );
    }
    switch (V) {
      case const (int):
        return int.parse(value) as V;
      case const (double):
        return double.parse(value) as V;
      case const (bool):
        return (value == 'true') as V;
      case const (List<dynamic>):
        return List.unmodifiable(jsonDecode(value)) as V;
      case const (Map<dynamic, dynamic>):
        return Map.unmodifiable(jsonDecode(value)) as V;
      case const (String):
      default:
        return value as V;
    }
  }

  Future<List<String>> getAllKeys([Transaction? txn]) async {
    if (_quickAccessCachedKeys != null) return _quickAccessCachedKeys!.toList();

    final executor = txn ?? boxCollection._db;

    final result = await executor.query(name, columns: ['k']);
    final keys = result.map((row) => row['k'] as String).toList();

    _quickAccessCachedKeys = keys.toSet();
    return keys;
  }

  Future<Map<String, V>> getAllValues([Transaction? txn]) async {
    final executor = txn ?? boxCollection._db;

    final result = await executor.query(name);
    return Map.fromEntries(
      result.map(
        (row) => MapEntry(row['k'] as String, _fromString(row['v']) as V),
      ),
    );
  }

  Future<V?> get(String key, [Transaction? txn]) async {
    if (_quickAccessCache.containsKey(key)) {
      final value = _quickAccessCache[key];
      if (quickAccessCacheSize != null) _cache(key, value);
      return value;
    }

    final executor = txn ?? boxCollection._db;

    final result = await executor.query(
      name,
      columns: ['v'],
      where: 'k = ?',
      whereArgs: [key],
    );

    final value = result.isEmpty ? null : _fromString(result.single['v']);
    _cache(key, value);
    return value;
  }

  Future<List<V?>> getAll(List<String> keys, [Transaction? txn]) async {
    if (!keys.any((key) => !_quickAccessCache.containsKey(key))) {
      final values = keys.map((key) => _quickAccessCache[key]).toList();
      if (quickAccessCacheSize != null) {
        for (var i = 0; i < keys.length; i++) {
          _cache(keys[i], values[i]);
        }
      }
      return values;
    }

    // The SQL operation might fail with more than 1000 keys. We define some
    // buffer here and half the amount of keys recursively for this situation.
    const getAllMax = 800;
    if (keys.length > getAllMax) {
      final half = keys.length ~/ 2;
      return [
        ...(await getAll(keys.sublist(0, half))),
        ...(await getAll(keys.sublist(half))),
      ];
    }

    final executor = txn ?? boxCollection._db;

    final list = <V?>[];

    final result = await executor.query(
      name,
      where: 'k IN (${keys.map((_) => '?').join(',')})',
      whereArgs: keys,
    );
    final resultMap = Map<String, V?>.fromEntries(
      result.map((row) => MapEntry(row['k'] as String, _fromString(row['v']))),
    );

    // We want to make sure that they values are returnd in the exact same
    // order than the given keys. That's why we do this instead of just return
    // `resultMap.values`.
    list.addAll(keys.map((key) => resultMap[key]));

    resultMap.forEach(_cache);

    return list;
  }

  Future<void> put(String key, V val) async {
    final txn = boxCollection._activeBatch;

    final params = {'k': key, 'v': _toString(val)};
    if (txn == null) {
      await boxCollection._db.insert(
        name,
        params,
        conflictAlgorithm: ConflictAlgorithm.replace,
      );
    } else {
      txn.insert(name, params, conflictAlgorithm: ConflictAlgorithm.replace);
    }

    _cache(key, val, txn);
    _quickAccessCachedKeys?.add(key);
    return;
  }

  Future<void> delete(String key, [Batch? txn]) async {
    txn ??= boxCollection._activeBatch;

    if (txn == null) {
      await boxCollection._db.delete(name, where: 'k = ?', whereArgs: [key]);
    } else {
      txn.delete(name, where: 'k = ?', whereArgs: [key]);
    }

    // Set to null instead remove() so that inside of transactions null is
    // returned.
    _cache(key, null, txn);
    _quickAccessCachedKeys?.remove(key);
    return;
  }

  Future<void> deleteAll(List<String> keys, [Batch? txn]) async {
    txn ??= boxCollection._activeBatch;

    final placeholder = keys.map((_) => '?').join(',');
    if (txn == null) {
      await boxCollection._db.delete(
        name,
        where: 'k IN ($placeholder)',
        whereArgs: keys,
      );
    } else {
      txn.delete(name, where: 'k IN ($placeholder)', whereArgs: keys);
    }

    for (final key in keys) {
      _cache(key, null, txn);
      _quickAccessCachedKeys?.removeAll(keys);
    }
    return;
  }

  void clearQuickAccessCache() {
    _quickAccessCache.clear();
    _uncommittedWrites.clear();
    _quickAccessCachedKeys = null;
  }

  Future<void> clear([Batch? txn]) async {
    txn ??= boxCollection._activeBatch;

    if (txn == null) {
      await boxCollection._db.delete(name);
    } else {
      txn.delete(name);
    }

    clearQuickAccessCache();
  }
}
