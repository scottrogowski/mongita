import pytest

from mongita import results
from mongita.test.util import TEST_DOCS, CLIENTS, multi_database, mongita_test_dir


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_delete_one(multi_database):
    client, coll, imr = multi_database
    with pytest.raises(TypeError):
        coll.delete_one()
    dor = coll.delete_one({})
    assert isinstance(dor, results.DeleteResult)
    assert isinstance(repr(dor), str)
    assert dor.deleted_count == 1
    remaining_ids = [d['_id'] for d in coll.find({})]
    assert len(remaining_ids) == len(TEST_DOCS) - 1
    dor = coll.delete_one({'_id': remaining_ids[-1]})
    assert dor.deleted_count == 1
    dor = coll.delete_one({'_id': remaining_ids[-1]})
    assert dor.deleted_count == 0
    assert coll.count_documents({}) == len(TEST_DOCS) - 2

    dor = coll.delete_one({'_id': 'never_existed'})
    assert dor.deleted_count == 0


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_delete_many(multi_database):
    client, coll, imr = multi_database
    with pytest.raises(TypeError):
        coll.delete_many()
    dor = coll.delete_many({})
    assert isinstance(dor, results.DeleteResult)
    assert dor.deleted_count == len(TEST_DOCS)
    assert coll.find_one({'_id': imr.inserted_ids[0]}) is None
    assert coll.find_one() is None
    assert coll.count_documents({}) == 0

    imr = coll.insert_many(TEST_DOCS)
    assert coll.count_documents({}) == len(TEST_DOCS)
    dor = coll.delete_many({'_id': imr.inserted_ids[0]})
    assert coll.find_one({'_id': imr.inserted_ids[0]}) is None
    assert coll.count_documents({}) == len(TEST_DOCS) - 1

    dor = coll.delete_many({'kingdom': 'mammal'})
    num_mammals = sum(1 for d in TEST_DOCS if d.get('kingdom') == 'mammal')
    assert dor.deleted_count == num_mammals - 1
    assert coll.count_documents({}) == len(TEST_DOCS) - num_mammals

    dor = coll.delete_many({'kingdom': 'fish'})
    assert dor.deleted_count == 0
    assert coll.count_documents({}) == len(TEST_DOCS) - num_mammals