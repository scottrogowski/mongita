import copy
from datetime import date
from numbers import Number
import os
import sys
import shutil


import bson
import pymongo
import pytest

sys.path.append(os.getcwd().split('/tests')[0])

import mongita
from mongita import (MongitaClientMemory, MongitaClientDisk, ASCENDING, DESCENDING,
                     errors, results, cursor, collection, command_cursor, database,
                     engines, read_concern, write_concern, mongitasync)
from mongita.test.util import TEST_DOCS, CLIENTS, empty_database, single_database, multi_database, setup_one, setup_many, get_client, mongita_test_dir


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_nested(multi_database):
    client, coll, imr = multi_database

    assert set(coll.distinct('attrs.species')) == set([d['attrs']['species'] for d in TEST_DOCS if 'attrs' in d])

    assert not coll.find_one({'attrs.species': 'fake'})
    assert coll.find_one({'attrs.species': 'Suricata suricatta'})
    two_species = list(coll.find({'attrs.species': {'$in': ['Suricata suricatta',
                                                            'Mellivora capensis']}}))
    assert len(two_species) == 2
    assert set([s['name'] for s in two_species]) == {'Meercat', "Honey Badger"}

    assert coll.update_one({'attrs.species': 'Suricata suricatta'},
                           {'$set': {'attrs.adorable': True}})
    adorbs = coll.find_one({'attrs.adorable': True})
    assert adorbs
    assert adorbs['attrs']['adorable']
    assert coll.count_documents({'attrs.adorable': True}) == 1

    assert coll.update_one({'attrs.species': 'Suricata suricatta'},
                           {'$set': {'attrs.adorb_points': [1, 2, 3]}}).modified_count == 1

    assert coll.find_one({'attrs.adorb_points.0': 1})['attrs']['adorb_points'] == [1, 2, 3]

    assert coll.update_one({'attrs.species': 'Suricata suricatta'},
                           {'$set': {'attrs.adorb_points.5': 10}}).modified_count == 1

    assert coll.find_one({'attrs.adorb_points.0': 1})['attrs']['adorb_points'] == [1, 2, 3, None, None, 10]

    assert coll.update_one({'attrs.species': 'Suricata suricatta'},
                           {'$set': {'attrs.adorb_points.6.is.so': 'cute'}}).modified_count == 1

    # setting a list the wrong ways
    with pytest.raises(errors.MongitaError):
        assert coll.update_one({'attrs.species': 'Suricata suricatta'},
                               {'$set': {'attrs.adorb_points.seven': 'cute'}})
    with pytest.raises(errors.MongitaError):
        assert coll.update_one({'attrs.species': 'Suricata suricatta'},
                               {'$set': {'attrs.adorb_points.eight.boo': 'cute'}})
    with pytest.raises(errors.MongitaError):
        assert coll.update_one({'attrs.species': 'Suricata suricatta'},
                               {'$set': {'attrs.adorb_points.seven': 'cute'}})
    with pytest.raises(errors.MongitaError):
        assert coll.update_one({'attrs.species': 'Suricata suricatta'},
                               {'$set': {'attrs.adorb_points.-1.imaginary.boo': 'cute'}})
    with pytest.raises(errors.MongitaError):
        assert coll.update_one({'attrs.species': 'Suricata suricatta'},
                               {'$set': {'attrs.adorb_points.0.boo.hoo': 'cute'}})

    # addressing a list the wrong ways
    assert not coll.count_documents({'attrs.adorb_points.seven': 8})
    assert not coll.count_documents({'attrs.adorb_points.11': 8})
    assert not coll.count_documents({'attrs.adorb_points.0.hoo': 8})

    coll.create_index('species')
    assert coll.count_documents({'attrs.species': 'Suricata suricatta'}) == 1
    assert coll.update_one({'attrs.species': 'Suricata suricatta'},
                           {'$set': {'attrs.adorb_points': [1, 2, 3],
                                     'attrs.dict': {'hello': ['w', 'orld']}}}).modified_count == 1
    coll.create_index('attrs.adorb_points')
    coll.create_index('attrs.dict')

    assert coll.count_documents({}) == len(TEST_DOCS)
    assert coll.count_documents({'attrs.adorb_points': {'$eq': [1, 2, 3]}}) == 1
    assert coll.count_documents({'attrs.adorb_points': [1, 2, 3]}) == 1
    assert coll.count_documents({'attrs.dict': {'hello': ['w', 'orld']}}) == 1
    assert coll.count_documents({'attrs.adorb_points': [1, 2]}) == 0
    assert coll.count_documents({'attrs.dict': {'hello': ['w', 'orld!']}}) == 0


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_basic_validation(multi_database):
    client, coll, imr = multi_database

    with pytest.raises(errors.PyMongoError):
        coll.insert_one('')
    with pytest.raises(errors.PyMongoError):
        coll.insert_one('blah')
    with pytest.raises(errors.PyMongoError):
        coll.insert_one([])
    with pytest.raises(errors.PyMongoError):
        coll.insert_one(['sdasd'])
    with pytest.raises(errors.PyMongoError):
        coll.insert_one([{'a': 'b'}])
    with pytest.raises(errors.PyMongoError):
        coll.insert_one({'_id': 5, 'param': 'param'})


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_collection(multi_database):
    client, coll, imr = multi_database
    assert coll.name == 'snake_hunter'
    assert coll.full_name == 'db.snake_hunter'
    assert isinstance(repr(coll), str)
    with pytest.raises(errors.MongitaNotImplementedError):
        coll.aggregate_raw_batches()
    with pytest.raises(errors.MongitaNotImplementedError):
        coll.count()
    coll2 = coll.blah
    assert isinstance(coll2, collection.Collection)
    assert coll2.name == 'snake_hunter.blah'


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_database(multi_database):
    client, coll, imr = multi_database
    db = client.db
    assert db.name == 'db'
    assert isinstance(repr(db), str)
    assert db.list_collection_names() == ['snake_hunter']
    cc = db.list_collections()
    assert isinstance(cc, command_cursor.CommandCursor)
    with pytest.raises(errors.PyMongoError):
        cc.batch_size()
    with pytest.raises(AttributeError):
        cc.not_real_attr()

    coll2 = next(cc)
    cc.close()
    with pytest.raises(StopIteration):
        cc.next()

    assert isinstance(coll2, collection.Collection)
    assert coll2.name == 'snake_hunter'
    assert coll == coll2

    assert db['snake_hunter'] == db.snake_hunter
    assert db['snake_hunter_2'] == db.snake_hunter_2
    assert db.list_collection_names() == ['snake_hunter']
    assert isinstance(db.snake_hunter_3, collection.Collection)
    assert db.snake_hunter_2.count_documents({}) == 0
    assert db.snake_hunter.count_documents({}) == len(TEST_DOCS)
    db.drop_collection('snake_hunter')
    assert db.snake_hunter.count_documents({}) == 0

    # we don't have a collection initialized called db2 but this should run all the same
    db.drop_collection(db.snake_hunter_4)

    with pytest.raises(errors.MongitaNotImplementedError):
        db.add_son_manipulator()
    with pytest.raises(errors.MongitaNotImplementedError):
        db.dereference()

    with pytest.raises(errors.PyMongoError):
        db['$reserved']
    with pytest.raises(errors.PyMongoError):
        db['system.']
    with pytest.raises(errors.PyMongoError):
        db['']


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_client(multi_database):
    client, coll, imr = multi_database
    db = coll.database
    assert isinstance(repr(client), str)
    assert isinstance(db, database.Database)
    assert isinstance(client.engine, engines.engine_common.Engine)
    assert client.list_database_names() == ['db']
    cc = client.list_databases()
    assert isinstance(cc, command_cursor.CommandCursor)
    db2 = list(cc)[0]
    assert isinstance(db2, database.Database)
    assert db2.name == 'db'
    assert db == db2

    assert client['db'] == client.db
    assert client['db2'] == client.db2
    assert isinstance(db.db3, collection.Collection)
    assert client.db.list_collection_names() == ['snake_hunter']
    assert client.db2.list_collection_names() == []
    assert client.db2.snake_hunter.count_documents({}) == 0
    client.drop_database('db')
    assert client.db.list_collection_names() == []
    assert client.db.snake_hunter.count_documents({}) == 0

    # we don't have a database initialized called db4 but this should run all the same
    client.drop_database(client.db4)

    with pytest.raises(errors.MongitaNotImplementedError):
        client.close_cursor()

    with pytest.raises(errors.PyMongoError):
        client['$reserved']
    with pytest.raises(errors.PyMongoError):
        db['system.']
    with pytest.raises(errors.PyMongoError):
        client['']


@pytest.mark.parametrize('empty_database', CLIENTS, indirect=True)
def test_empty_client(empty_database):
    client, coll = empty_database
    assert client.list_database_names() == []
    assert client.db.list_collection_names() == []
    assert client.db.coll.count_documents({}) == 0


def test_bad_import():
    with pytest.raises(mongita.errors.MongitaNotImplementedError):
        mongita.InsertOne()
    with pytest.raises(AttributeError):
        mongita.mongodb_fictional_method()


# @pytest.mark.parametrize("client_class", CLIENTS)
# def test_common(client_class):
#     assert isinstance(repr(Location('a')), str)
#     assert Location(database='a', collection='b').path == 'a/b'
#     assert Location(database='a', collection='b', _id='c').path == 'a/b/c'
#     assert Location(database='a', _id='c').path == 'a/c'
#     assert Location(_id='c').path == 'c'


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_two_dbs_and_collections(multi_database):
    client, coll, imr = multi_database
    client.db.snakes_on_a_plane.insert_one({'motherfucking': 'snakes'})
    assert len(client.db.list_collection_names()) == 2
    assert 'snakes_on_a_plane' in client.db.list_collection_names()
    assert client.db.snakes_on_a_plane.count_documents({}) == 1

    client.test_db.snakes_on_a_plane.insert_one({'motherfucking': 'plane'})
    assert len(client.list_database_names()) == 2
    assert 'test_db' in client.list_database_names()
    assert client.test_db.snakes_on_a_plane.count_documents({}) == 1
    client.drop_database('test_db')


@pytest.mark.parametrize('empty_database', CLIENTS, indirect=True)
def test_not_real_drops(empty_database):
    client, coll = empty_database
    client.drop_database('not_real')
    client.db.drop_collection('not_real')


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_drop_and_add(multi_database):
    client, coll, imr = multi_database
    client.db.drop_collection('snake_hunter')
    assert client['db']['snake_hunter'].count_documents({}) == 0
    assert coll.count_documents({}) == 0
    coll.insert_one({'hello': 'world'})
    assert coll.count_documents({}) == 1
    client.db.drop_collection('snake_hunter')
    assert coll.count_documents({}) == 0
    client.db.snake_hunter.insert_one({'hello': 'world'})
    assert coll.count_documents({}) == 1


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_drop_and_add_database(multi_database):
    client, coll, imr = multi_database
    client.drop_database('db')
    assert client.db.snake_hunter.count_documents({}) == 0
    coll.insert_one({'hello': 'world'})
    assert coll.count_documents({}) == 1
    client.drop_database('db')
    assert coll.count_documents({}) == 0
    client.db.snake_hunter.insert_one({'hello': 'world'})
    assert coll.count_documents({}) == 1


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_drop_and_add_database_collection(multi_database):
    client, coll, imr = multi_database
    client.drop_database('db')
    client.db.drop_collection('snake_hunter')
    assert client.db.snake_hunter.count_documents({}) == 0
    coll.insert_one({'hello': 'world'})
    assert coll.count_documents({}) == 1
    client.drop_database('db')
    client.db.drop_collection('snake_hunter')
    assert coll.count_documents({}) == 0
    client.db.snake_hunter.insert_one({'hello': 'world'})
    assert coll.count_documents({}) == 1


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_drop_bug(multi_database):
    client, _, _ = multi_database
    database = 'ffer'
    collection = 'visits'
    client.drop_database(database)
    dest_coll = client[database][collection]
    assert dest_coll.count_documents({}) == 0
    client[database].drop_collection(collection)
    dest_coll.insert_many([{'1': '2'}, {'3': '4'}])
    dest_coll.insert_many([{'5': '6'}, {'7': '8'}])

    collection = 'prices'
    dest_coll = client[database][collection]
    assert dest_coll.count_documents({}) == 0
    client[database].drop_collection(collection)
    dest_coll.insert_many([{'1': '2'}, {'3': '4'}])
    dest_coll.insert_many([{'5': '6'}, {'7': '8'}])


def test_every_other_drop_bug(tmpdir):
    client, _ = get_client(MongitaClientDisk, tmpdir)
    client.db.snake_hunter_1.insert_many(TEST_DOCS)
    client.db.snake_hunter_2.insert_many(TEST_DOCS)
    client.db.snake_hunter_3.insert_many(TEST_DOCS)
    client.db.snake_hunter_4.insert_many(TEST_DOCS)
    client.db.snake_hunter_5.insert_many(TEST_DOCS)
    client.drop_database('db')
    client, _ = get_client(MongitaClientDisk, tmpdir)
    assert client.db.snake_hunter_1.count_documents({}) == 0
    assert client.db.snake_hunter_2.count_documents({}) == 0
    assert client.db.snake_hunter_3.count_documents({}) == 0
    assert client.db.snake_hunter_4.count_documents({}) == 0
    assert client.db.snake_hunter_5.count_documents({}) == 0


@pytest.mark.parametrize('empty_database', CLIENTS, indirect=True)
def test_list_dbs_collections(empty_database, tmpdir):
    client, _ = empty_database
    assert len(list(client.list_databases())) == 0
    assert len(list(client.db.list_collections())) == 0
    assert len(list(client.list_databases())) == 0

    client.db.coll.insert_one({'test': 'test'})
    client.close()

    client, _ = get_client(type(client), tmpdir)
    if isinstance(client, MongitaClientMemory):
        expected_cnt = 0
    else:
        expected_cnt = 1

    assert len(list(client.list_databases())) == expected_cnt
    assert len(list(client.db.list_collections())) == expected_cnt
    assert len(list(client.list_databases())) == expected_cnt