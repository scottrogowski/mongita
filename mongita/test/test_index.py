import pytest
from numbers import Number

import mongita
from mongita import errors, ASCENDING
from mongita.test.util import TEST_DOCS, CLIENTS, empty_database, single_database, multi_database, mongita_test_dir, get_client


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_indicies_basic(multi_database):
    client, coll, imr = multi_database

    with pytest.raises(mongita.errors.PyMongoError):
        coll.create_index('')
    with pytest.raises(mongita.errors.PyMongoError):
        coll.create_index(5)
    with pytest.raises(mongita.errors.PyMongoError):
        coll.create_index([])
    with pytest.raises(mongita.errors.PyMongoError):
        coll.create_index({'key': 1})
    with pytest.raises(mongita.errors.PyMongoError):
        coll.create_index([('key', ASCENDING), ('key2', ASCENDING)])
    with pytest.raises(mongita.errors.PyMongoError):
        coll.create_index([('key', 2)])
    with pytest.raises(mongita.errors.PyMongoError):
        coll.create_index('kingdom', background=True)

    idx_name = coll.create_index('kingdom')
    assert idx_name == 'kingdom_1'
    assert len(coll.index_information()) == 2
    coll.index_information()[1] == {'kingdom_1': {'key': [('kingdom', 1)]}}
    assert coll.count_documents({'kingdom': 'mammal'}) == \
        sum(1 for d in TEST_DOCS if d.get('kingdom') == 'mammal')
    assert coll.count_documents({'kingdom': 'reptile'}) == \
        sum(1 for d in TEST_DOCS if d.get('kingdom') == 'reptile')
    assert coll.count_documents({'kingdom': 'fish'}) == 0
    coll.drop_index(idx_name)

    idx_name = coll.create_index([('kingdom', -1)])
    assert idx_name == 'kingdom_-1'
    assert coll.count_documents({'kingdom': 'mammal'}) == \
        sum(1 for d in TEST_DOCS if d.get('kingdom') == 'mammal')
    assert coll.count_documents({'kingdom': 'reptile'}) == \
        sum(1 for d in TEST_DOCS if d.get('kingdom') == 'reptile')
    assert coll.count_documents({'kingdom': 'fish'}) == 0

    assert coll.insert_one(TEST_DOCS[0]).inserted_id
    assert coll.count_documents({'kingdom': 'mammal'}) == \
        sum(1 for d in TEST_DOCS if d.get('kingdom') == 'mammal') + 1
    assert coll.delete_one({'kingdom': 'reptile'}).deleted_count == 1
    assert coll.count_documents({'kingdom': 'reptile'}) == \
        sum(1 for d in TEST_DOCS if d.get('kingdom') == 'reptile') - 1

    coll.drop_index(idx_name)

    idx_name = coll.create_index('kingdom')
    coll.drop_index('kingdom_1')

    idx_name = coll.create_index('kingdom')
    coll.drop_index([('kingdom', 1)])

    idx_name = coll.create_index('kingdom')
    with pytest.raises(mongita.errors.PyMongoError):
        coll.drop_index(None)
    with pytest.raises(mongita.errors.PyMongoError):
        coll.drop_index('kingdom1')
    with pytest.raises(mongita.errors.PyMongoError):
        coll.drop_index('kingdom__1')
    with pytest.raises(mongita.errors.PyMongoError):
        coll.drop_index('kingdom_a')


@pytest.mark.parametrize('single_database', CLIENTS[1:], indirect=True)
def test_indicies_insert(single_database, tmpdir):
    """When we insert documents from the DB, are the relevant indices also updated?"""
    # Insert some docs before the index, some after.
    client, coll, imr = single_database
    idx_name = coll.create_index('name')
    coll.insert_many(TEST_DOCS[1:])

    metadata = client.db.snake_hunter._Collection__get_metadata()
    assert len(metadata['indexes'][idx_name]['idx']) == 8
    assert coll.count_documents({'name': TEST_DOCS[2]['name']}) == 1

    # Close and re-open.
    client.close()
    client, _ = get_client(type(client), tmpdir)
    coll = client.db.snake_hunter

    # If we drop our index, can we still search?
    coll.drop_index(idx_name)
    docs = coll.find({'name': TEST_DOCS[2]['name']})
    assert len(list(docs)) == 1

    metadata = client.db.snake_hunter._Collection__get_metadata()
    assert idx_name not in metadata['indexes']

    idx_name = coll.create_index('name')
    metadata = client.db.snake_hunter._Collection__get_metadata()
    assert len(metadata['indexes'][idx_name]['idx']) == 8

    assert coll.count_documents({'name': TEST_DOCS[2]['name']}) == 1


@pytest.mark.parametrize('single_database', CLIENTS[1:], indirect=True)
def test_indicies_delete(single_database):
    """When we delete documents from the DB, are the relevant indices also updated?"""
    # Insert some docs before the index, some after.
    client, coll, imr = single_database
    idx_name = coll.create_index('name')
    coll.insert_many(TEST_DOCS[1:])

    # Now delete one.
    coll.delete_one({'name': TEST_DOCS[0]['name']})

    metadata = client.db.snake_hunter._Collection__get_metadata()
    assert len(metadata['indexes'][idx_name]['idx']) == len(TEST_DOCS) -1


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_indicies_filters(multi_database):
    client, coll, imr = multi_database

    coll.create_index('weight')
    coll.create_index('kingdom')
    assert coll.count_documents({'weight': {'$eq': 6}}) == \
        sum(1 for d in TEST_DOCS if d.get('weight') == 6)
    assert coll.count_documents({'weight': {'$ne': 6}}) == \
        sum(1 for d in TEST_DOCS if d.get('weight') != 6)
    assert coll.count_documents({'weight': {'$lt': 6}}) == \
        sum(1 for d in TEST_DOCS if isinstance(d.get('weight'), Number) and d.get('weight') < 6)
    assert coll.count_documents({'weight': {'$lte': 6}}) == \
        sum(1 for d in TEST_DOCS if isinstance(d.get('weight'), Number) and d.get('weight') <= 6)
    assert coll.count_documents({'weight': {'$gt': 6}}) == \
        sum(1 for d in TEST_DOCS if isinstance(d.get('weight'), Number) and d.get('weight') > 6)
    assert coll.count_documents({'weight': {'$gte': 6}}) == \
        sum(1 for d in TEST_DOCS if isinstance(d.get('weight'), Number) and d.get('weight') >= 6)
    assert coll.count_documents({'weight': {'$gte': 6}, 'kingdom': 'bird'}) == 0

    assert coll.count_documents({'kingdom': {'$in': ['bird', 'reptile']}}) == \
        sum(1 for d in TEST_DOCS if d.get('kingdom') in ['bird', 'reptile'])
    assert coll.count_documents({'kingdom': {'$nin': ['bird', 'reptile']}}) == \
        sum(1 for d in TEST_DOCS if d.get('kingdom') not in ['bird', 'reptile'])

    assert coll.count_documents({'weight': {'$gt': 6, '$eq': .75}}) == 0

    # for corner cases of handling no remaining keys
    assert coll.count_documents({'weight': {'$lt': 0}}) == 0
    assert coll.count_documents({'weight': {'$lt': 0, '$gt': 1000}}) == 0

    with pytest.raises(mongita.errors.PyMongoError):
        coll.count_documents({'weight': {'$eqq': 6}})

    with pytest.raises(mongita.errors.PyMongoError):
        coll.count_documents({'kingdom': {'$in': 'bird'}})
    with pytest.raises(mongita.errors.PyMongoError):
        coll.count_documents({'kingdom': {'$nin': 'bird'}})


@pytest.mark.parametrize('empty_database', CLIENTS, indirect=True)
def test_indicies_flow(empty_database):
    client, _ = empty_database
    coll = client.db.coll
    coll.create_index("weight")
    assert len(coll.index_information()) == 2

    assert coll.count_documents({}) == 0
    inserted_ids = coll.insert_many(TEST_DOCS).inserted_ids
    assert len(inserted_ids) == len(TEST_DOCS)

    assert len(coll.index_information()) == 2

    weight_lt_3 = len([d for d in TEST_DOCS if isinstance(d.get('weight'), Number) and d.get('weight') < 3])
    assert coll.count_documents({'weight': {'$lt': 3}}) == weight_lt_3
    ur = coll.update_many({'weight': {'$lt': 3}}, {'$set': {'weight': 5}})
    assert ur.matched_count == weight_lt_3
    assert ur.modified_count == weight_lt_3

    assert coll.count_documents({'weight': {'$lt': 3}}) == 0
    assert coll.count_documents({'weight': {'$gte': 3}}) == len(TEST_DOCS) - 2

    ro = coll.replace_one({'weight': {'$lt': 3}}, {})
    assert ro.matched_count == 0
    assert ro.modified_count == 0

    ro = coll.replace_one({'_id': inserted_ids[0]}, {'weight': 1.5})
    assert ro.matched_count == 1
    assert ro.modified_count == 1

    assert coll.count_documents({'weight': {'$lt': 3}}) == 1
    assert coll.find_one({'_id': inserted_ids[0]}).get('weight') == 1.5

    for doc_id in inserted_ids:
        ro = coll.replace_one({'_id': doc_id}, {'no_weight': 'here'})
        assert ro.matched_count == 1
        assert ro.modified_count == 1

    assert coll.count_documents({'weight': {'$lt': 3}}) == 0
    assert coll.count_documents({'weight': {'$gte': 3}}) == 0

    for doc_id in inserted_ids:
        ro = coll.replace_one({'_id': doc_id}, {'weight': 7})
        assert ro.matched_count == 1
        assert ro.modified_count == 1

    assert coll.count_documents({'weight': {'$lt': 3}}) == 0
    assert coll.count_documents({'weight': {'$gte': 3}}) == len(TEST_DOCS)

    dmr = coll.delete_many({'weight': 7})
    assert dmr.deleted_count == len(TEST_DOCS)
    assert coll.count_documents({'weight': 7}) == 0
    assert coll.count_documents({}) == 0


@pytest.mark.parametrize('empty_database', CLIENTS, indirect=True)
def test_immediate_index(empty_database, tmpdir):
    client, coll = empty_database
    assert len(client.a.b.index_information()) == 1

    client, _ = get_client(type(client), tmpdir)
    client.a.c.create_index("hello")
    client.a.c.insert_one({'hello': 'world'})
    assert client.a.c.count_documents({'hello': 'world'}) == 1

    client, _ = get_client(type(client), tmpdir)
    with pytest.raises(errors.OperationFailure):
        client.a.d.drop_index("hello")