import shutil

import pytest

from mongita import MongitaClientDisk, errors
from mongita.test.util import TEST_DOCS, empty_database, single_database, multi_database, get_client, mongita_test_dir


@pytest.mark.parametrize('empty_database', [MongitaClientDisk], indirect=True)
def test_secure_disk(empty_database):
    client, _ = empty_database
    with pytest.raises(errors.InvalidName):
        client['../evil']['./very'].insert_one({'boo': 'boo'})
    client.close()

    client['CON']['NUL'].insert_one({'boo': 'boo'})
    assert 'CON.NUL' in client.engine._cache
    full_path = client.engine._get_full_path('CON.NUL')
    assert set(client.list_database_names()) == {'CON'}
    assert list(client.CON.list_collection_names()) == ['NUL']
    full_path = client.engine._get_full_path('CON.NUL')
    assert not full_path.startswith('CON')
    assert not full_path[len(str(client.engine.base_storage_path)) + 1:].startswith('CON')

    # long name
    with pytest.raises(errors.InvalidName):
        client.db.longlonglonglonglonglonglonglonglonglonglonglonglonglonglonglongl.insert_one({'boo': 'boo'})

    # bad key. Cannot start with $
    with pytest.raises(errors.InvalidName):
        client.db.c.insert_one({'$boo': 'boo'})


@pytest.mark.parametrize('multi_database', [MongitaClientDisk], indirect=True)
def test_close_disk(multi_database, tmpdir):
    """ Close on disk should delete only the cache """
    client, coll, imr = multi_database
    assert client.engine._cache
    assert coll.count_documents({}) == len(TEST_DOCS)
    coll.create_index('kingdom')
    client.close()
    assert not client.engine._cache
    assert len(list(client.list_databases())) == 1
    assert len(list(client.db.list_collections())) == 1
    assert coll.count_documents({}) == len(TEST_DOCS)
    assert client.engine._cache
    assert set(coll.distinct('name')) == set(d['name'] for d in TEST_DOCS)
    client.close()
    assert not client.engine._cache
    client, _ = get_client(type(client), tmpdir)
    assert not client.engine._cache
    assert client.db.list_collection_names() == ['snake_hunter']
    assert client.db.snake_hunter.count_documents({}) == len(TEST_DOCS)
    assert client.engine._cache
    assert set(coll.distinct('name')) == set(d['name'] for d in TEST_DOCS)
    client.close()

    # remove the whole thing. It should get recreated
    shutil.rmtree(tmpdir)
    tmpdir.mkdir()
    client, _ = get_client(type(client), tmpdir)
    assert not client.engine._cache
    assert client.db.snake_hunter.count_documents({}) == 0
    dor = client.db.snake_hunter.delete_one({'_id': 'fake_id'})
    assert dor.deleted_count == 0


@pytest.mark.parametrize('multi_database', [MongitaClientDisk], indirect=True)
def test_graceful_deletion(multi_database, tmpdir):
    client, coll, imr = multi_database
    assert coll.find_one({'_id': imr.inserted_ids[0]})
    assert len(list(coll.find({}))) == len(TEST_DOCS)
    client.close()

    shutil.rmtree(tmpdir)
    tmpdir.mkdir()
    client, _ = get_client(type(client), tmpdir)
    assert list(client.list_databases()) == []
    coll = client.db.snake_hunter
    assert not coll.find_one({'_id': imr.inserted_ids[0]})
    dor = coll.delete_one({'_id': imr.inserted_ids[1]})
    assert dor.deleted_count == 0
    assert coll.count_documents({}) == 0


@pytest.mark.parametrize('multi_database', [MongitaClientDisk], indirect=True)
def test_flush(multi_database, tmpdir):
    # Addresses a bug when we don't flush fast enough
    client, _, _ = multi_database
    client.db.coll.insert_many(TEST_DOCS * 1000)
    client, _ = get_client(type(client), tmpdir)
    assert client.db.coll.count_documents({}) == len(TEST_DOCS) * 1000


@pytest.mark.parametrize('empty_database', [MongitaClientDisk], indirect=True)
def test_defrag(empty_database, tmpdir):
    client, _ = empty_database
    client.db.coll.create_index('val')
    client.db.coll.insert_many(TEST_DOCS * 100)
    fh = client.engine._get_coll_fh('db.coll')
    fh.seek(0, 2)
    pos = fh.tell()
    ur = client.db.coll.delete_many({'val': {'$lt': .25}})
    fh.seek(0, 2)
    assert fh.tell() == pos

    client.close()
    client, _ = get_client(type(client), tmpdir)
    ur = client.db.coll.update_many({'val': {'$gt': .5}}, {'$set': {'attrs': {}, 'spotted': None}})
    assert ur.modified_count == len([d for d in TEST_DOCS if d.get('val') and d['val'] > .5]) * 100
    fh = client.engine._get_coll_fh('db.coll')
    fh.seek(0, 2)
    assert fh.tell() < pos


def test_two_connections_disk(tmpdir):
    client1, _ = get_client(MongitaClientDisk, tmpdir)
    client1.db.snake_hunter.insert_one({'hello': 'world'})
    client2, _ = get_client(MongitaClientDisk, tmpdir)
    assert client1.engine is client2.engine
    assert client2.db.snake_hunter.count_documents({}) == 1