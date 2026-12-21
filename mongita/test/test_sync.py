import pymongo
import pytest

from mongita import MongitaClientDisk, mongitasync
from mongita.test.util import TEST_DOCS, empty_database, single_database, multi_database, get_client, mongita_test_dir


@pytest.fixture
def empty_pymongo():
    # Setup.
    db_name = 'mongita_test'
    pymongo.MongoClient().drop_database(db_name)
    yield db_name

    # Teardown
    pymongo.MongoClient().drop_database(db_name)


def test_sync_basic(empty_pymongo, monkeypatch, tmpdir):
    db_name = empty_pymongo
    with pytest.raises(AssertionError):
        mongitasync('mongita', 'mongodb', [])

    mongita_client, _ = get_client(MongitaClientDisk, tmpdir)
    mongita_client.mongita_test.snake_hunter.insert_many(TEST_DOCS)
    assert mongita_client[db_name].list_collection_names() == ['snake_hunter']
    assert mongita_client[db_name]['snake_hunter'].count_documents({}) == len(TEST_DOCS)
    mongitasync('mongita', 'mongodb', db_name, source_uri=tmpdir, force=True)
    mongodb_client = pymongo.MongoClient()
    assert mongodb_client.mongita_test.snake_hunter.count_documents({}) == len(TEST_DOCS)
    assert set(d['name'] for d in mongodb_client.mongita_test.snake_hunter.find({})) \
        == set(d['name'] for d in TEST_DOCS)

    monkeypatch.setattr('builtins.input', lambda: "y")
    mongita_client.mongita_test.snake_hunter_2.insert_many(TEST_DOCS)
    mongitasync('mongita', 'mongodb', 'mongita_test.snake_hunter_2', source_uri=tmpdir)
    assert mongodb_client.mongita_test.snake_hunter_2.count_documents({}) == len(TEST_DOCS)
    assert set(d['name'] for d in mongodb_client.mongita_test.snake_hunter_2.find({})) \
        == set(d['name'] for d in TEST_DOCS)

    # dont drop database
    monkeypatch.setattr('builtins.input', lambda: "n")
    mongita_client.mongita_test.snake_hunter_3.insert_many(TEST_DOCS)
    mongitasync('mongita', 'mongodb', db_name, source_uri=tmpdir)
    assert mongodb_client.mongita_test.snake_hunter_3.count_documents({}) == 0
    assert mongodb_client.mongita_test.snake_hunter_2.count_documents({}) == len(TEST_DOCS)

    # do drop database
    monkeypatch.setattr('builtins.input', lambda: "yesall")
    mongita_client.drop_database(db_name)
    mongita_client.mongita_test.snake_hunter_3.insert_many(TEST_DOCS)
    mongitasync('mongita', 'mongodb', db_name, source_uri=tmpdir)
    assert mongodb_client.mongita_test.snake_hunter_3.count_documents({}) == len(TEST_DOCS)
    assert mongodb_client.mongita_test.snake_hunter_2.count_documents({}) == 0

    # > 1000 documents
    mongita_client.mongita_test.drop_collection('snake_hunter_3')
    mongita_client.mongita_test.snake_hunter_3.insert_many(TEST_DOCS * 150)
    mongitasync('mongita', 'mongodb', db_name, source_uri=tmpdir)
    assert mongodb_client.mongita_test.snake_hunter_3.count_documents({}) == len(TEST_DOCS) * 150

    # other direction. Two collections
    mongita_client.drop_database(db_name)
    mongodb_client.mongita_test.snake_hunter_2.insert_many(TEST_DOCS)
    mongitasync('mongodb', 'mongita', ['mongita_test.snake_hunter_2',
                                       'mongita_test.snake_hunter_3'],
                source_uri='mongodb://localhost:27017', destination_uri=tmpdir)
    assert mongita_client.mongita_test.snake_hunter_2.count_documents({}) == len(TEST_DOCS)
    assert mongita_client.mongita_test.snake_hunter_3.count_documents({}) == len(TEST_DOCS) * 150
