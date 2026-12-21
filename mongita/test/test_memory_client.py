from datetime import date

import bson
import pytest

from mongita import MongitaClientMemory, errors
from mongita.test.util import TEST_DOCS, empty_database, single_database, multi_database, get_client, mongita_test_dir


@pytest.mark.parametrize('multi_database', [MongitaClientMemory], indirect=True)
def test_close_memory(multi_database, tmpdir):
    """ Close on memory should delete everything """
    client, coll, imr = multi_database
    assert coll.count_documents({}) == len(TEST_DOCS)
    assert client.engine._cache
    client.close()
    assert not client.engine._cache
    assert coll.count_documents({}) == 0
    assert set(coll.distinct('name')) == set()
    client.close()
    assert not client.engine._cache
    client, _ = get_client(type(client), tmpdir)
    assert not client.engine._cache
    assert client.db.snake_hunter.count_documents({}) == 0
    assert set(coll.distinct('name')) == set()


@pytest.mark.parametrize('multi_database', [MongitaClientMemory], indirect=True)
def test_strict(multi_database):
    client, coll, imr = multi_database
    assert not client.engine._strict

    im = coll.insert_one({'reason': 'bad date', 'dt': date(2020, 1, 1)})
    assert im.inserted_id
    imr = coll.insert_many([{'reason': 'bad date', 'dt': date(2020, 1, 1)},
                            {'reason': 'ok', 'dt': '2020-01-01'}])
    assert len(imr.inserted_ids) == 2
    client.close()

    client = MongitaClientMemory(strict=True)
    assert client.engine._strict
    coll = client.db.snake_hunter
    with pytest.raises(bson.errors.InvalidDocument):
        coll.insert_one({'reason': 'bad date', 'dt': date(2020, 1, 1), 'myid': 0})
    with pytest.raises(errors.PyMongoError):
        coll.insert_many([{'reason': 'ok', 'dt': '2020-01-01', 'myid': 1},
                          {'reason': 'bad date', 'dt': date(2020, 1, 1), 'myid': 2},
                          {'reason': 'ok', 'dt': '2020-01-01', 'myid': 3}])
    assert coll.count_documents({'myid': {'$in': [1, 3]}}) == 1
    assert coll.count_documents({'myid': {'$in': [2]}}) == 0
    with pytest.raises(errors.PyMongoError):
        coll.insert_many([{'reason': 'ok', 'dt': '2020-01-01', 'myid': 4},
                          {'reason': 'bad date', 'dt': date(2020, 1, 1), 'myid': 5},
                          {'reason': 'ok', 'dt': '2020-01-01', 'myid': 6}], ordered=False)
    assert coll.count_documents({'myid': {'$in': [4, 6]}}) == 2
    assert coll.count_documents({'myid': {'$in': [5]}}) == 0

    coll.create_index("weight")
    client.close()
    client = MongitaClientMemory(strict=True)
    coll = client.db.snake_hunter
    assert len(coll.index_information()) == 1


def test_two_connections_memory(tmpdir):
    client1, _ = get_client(MongitaClientMemory, tmpdir)
    client1.db.snake_hunter.insert_one({'hello': 'world'})
    client2, _ = get_client(MongitaClientMemory, tmpdir)
    assert client1.engine is not client2.engine
    assert client2.db.snake_hunter.count_documents({}) == 0