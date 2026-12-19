"""Tests for thread safe access."""

import pytest
from concurrent.futures import ThreadPoolExecutor
from numbers import Number

from mongita.test.util import TEST_DOCS, CLIENTS, empty_database, single_database, multi_database, mongita_test_dir, random

# Util functions for thread execution.
def replace_one(args):
    if len(args) > 3:
        coll, filter, doc, upsert = args
    else:
        coll, filter, doc = args
        upsert = False
    
    coll.replace_one(filter, doc, upsert = upsert)


@pytest.mark.parametrize('empty_database', [CLIENTS], indirect=True)
def test_thread_safe_io(empty_database):
    client, _ = empty_database
    def insert_one(doc):
        client.db.snake_hunter.insert_one(doc)

    docs = [dict(d) for d in TEST_DOCS * 8]
    for i, doc in enumerate(docs):
        doc['i'] = i
    with ThreadPoolExecutor(max_workers=3) as executor:
        executor.map(insert_one, docs)
    for doc in docs:
        assert client.db.snake_hunter.find_one({'i': i})
    assert client.db.snake_hunter.count_documents({}) == len(TEST_DOCS) * 8
    assert client.db.snake_hunter.count_documents({'name': 'Human'}) == 8


def flatten(list_of_lists):
    return [y for x in list_of_lists for y in x]


@pytest.mark.parametrize('empty_database', [CLIENTS], indirect=True)
def test_thread_safe_im(empty_database):
    client, _ = empty_database
    def insert_many(docs):
        client.db.snake_hunter.insert_many(docs)

    list_docs = []
    cur_list = []
    for i, doc in enumerate(TEST_DOCS * 8):
        doc['i'] = i
        cur_list.append(doc)
        if i % 4 == 0:
            list_docs.append(cur_list)
            cur_list = []
    list_docs.append(cur_list)

    with ThreadPoolExecutor(max_workers=3) as executor:
        executor.map(insert_many, list_docs)
    for doc in flatten(list_docs):
        assert client.db.snake_hunter.find_one({'i': doc['i']})
    assert client.db.snake_hunter.count_documents({}) == len(TEST_DOCS) * 8
    assert client.db.snake_hunter.count_documents({'name': 'Human'}) == 8


@pytest.mark.parametrize('multi_database', [CLIENTS], indirect=True)
def test_thread_safe_uo(multi_database):
    client, coll, imr = multi_database

    def update_one(tup):
        filter, replacement = tup
        coll.update_one(filter, replacement)

    tups = []
    for doc in coll.find({}):
        tups.append(({'_id': doc['_id']}, {'$set': {'name': 'BOOP'}}))
        tups.append(({'_id': doc['_id']}, {'$set': {'attrs.species': 'BEEP'}}))
    random.shuffle(tups)

    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(update_one, tups)

    assert coll.count_documents({}) == len(TEST_DOCS)
    assert coll.count_documents({'name': 'BOOP'}) == len(TEST_DOCS)
    assert coll.count_documents({'attrs.species': 'BEEP'}) == len(TEST_DOCS)

    coll.create_index('kingdom')
    coll.create_index('weight')
    tups = []
    for doc in coll.find({}):
        tups.append(({'_id': doc['_id']}, {'$set': {'kingdom': 'BAM'}}))
        tups.append(({'_id': doc['_id']}, {'$set': {'weight': 7}}))
    random.shuffle(tups)

    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(update_one, tups)

    assert coll.count_documents({}) == len(TEST_DOCS)
    assert coll.count_documents({'name': 'BOOP'}) == len(TEST_DOCS)
    assert coll.count_documents({'attrs.species': 'BEEP'}) == len(TEST_DOCS)
    assert coll.count_documents({'kingdom': 'BAM'}) == len(TEST_DOCS)
    assert coll.count_documents({'weight': 7}) == len(TEST_DOCS)
    assert coll.count_documents({'weight': 8}) == 0

    tups = []
    for doc in coll.find({}):
        tups.append(({'_id': doc['_id']}, {'$inc': {'weight': 1}}))
    random.shuffle(tups)

    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(update_one, tups)

    assert coll.count_documents({}) == len(TEST_DOCS)
    assert coll.count_documents({'weight': 8}) == len(TEST_DOCS)


@pytest.mark.parametrize('multi_database', [CLIENTS], indirect=True)
def test_thread_safe_update_many(multi_database):
    client, coll, imr = multi_database

    def um(tup):
        filter, update = tup
        coll.update_many(filter, update)

    weights = coll.distinct('weight')
    assert set(weights) == set(filter(None, [d.get('weight') for d in TEST_DOCS]))
    weights = [w for w in weights if isinstance(w, Number)]
    mid_weight = sorted(weights)[int(len(weights) / 2)]

    um(({}, {'$set': {'age': 5}}))
    assert coll.distinct('age') == [5]

    tups = [
        ({'weight': {'$lt': mid_weight}}, {'$inc': {'age': 2}}),
        ({'weight': {'$gte': mid_weight}}, {'$inc': {'age': 5}}),
        ({'weight': {'$lt': mid_weight}}, {'$inc': {'age': 5}}),
        ({'weight': {'$gte': mid_weight}}, {'$inc': {'age': 2}}),
        ({'weight': {'$gte': 0}}, {'$inc': {'age': 8}}),
        ({'weight': {'$eq': 'catweight'}}, {'$set': {'age': 20}}),
        ({'name': 'Placeholder'}, {'$set': {'age': -1}}),
    ]
    random.shuffle(tups)

    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(um, tups)

    assert set(coll.distinct('age')) == {20, -1}

    # Upsert should trigger an error because we don't support it because it's dumb
    # (we test this elsewhere but this seems like a pytest / concurrency bug)
    # We are losing coverage in the "no upsert" line after running this
    tups = [(), ()]
    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(lambda x: coll.update_many({}, {'$set': {'age': 30}}, upsert=True), tups)
    assert set(coll.distinct('age')) == {20, -1}


@pytest.mark.parametrize('multi_database', [CLIENTS], indirect=True)
def test_thread_safe_replace_one_a(multi_database, tmpdir):
    client, coll, imr = multi_database

    assert coll.count_documents({'name': 'Meercat'})
    replace_one((coll, {'name': 'Meercat'}, {'hello': 'world', 'a': 'b'}))
    assert coll.find_one({'hello': 'world'})['a'] == 'b'
    assert not coll.count_documents({'name': 'Meercat'})

    tups = [
        (coll, {'name': 'Secretarybird'}, {'bird': 'bird1'}),
        (coll, {'name': 'Secretarybird'}, {'bird': 'bird2'})
    ]
    random.shuffle(tups)
    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(replace_one, tups)
    assert coll.count_documents({'bird': 'bird1'}) + \
           coll.count_documents({'bird': 'bird2'}) == 1

    replace_one((coll, {}, {'goodbye': 'world', 'y': 'z'}))
    assert coll.find_one({'goodbye': 'world'})['y'] == 'z'

    # Test replacing two documents with no filter
    # This might feel like we should have both bird3 and bird4 but actually
    # Concurrency allows multiple replaces on the same document just fine
    tups = [
        (coll, {}, {'bird': 'bird3'}),
        (coll, {}, {'bird': 'bird4'})
    ]
    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(replace_one, tups)
    assert coll.count_documents({'bird': 'bird3'}) + \
           coll.count_documents({'bird': 'bird4'}) == 1


@pytest.mark.parametrize('multi_database', [CLIENTS], indirect=True)
def test_thread_safe_replace_one_b(multi_database, tmpdir):
    client, coll, imr = multi_database
    # Now this should definitely result in two different replaces. We are
    # pulling two birds with weight <2 and changing their weight to > 2
    tups = [
        (coll, {'weight': {'$lt': 3}}, {'weight': 4, 'bird': 'bird5'}),
        (coll, {'weight': {'$lt': 3}}, {'weight': 5, 'bird': 'bird6'}),
    ]
    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(replace_one, tups)
    assert coll.count_documents({'bird': 'bird5'}) + \
           coll.count_documents({'bird': 'bird6'}) == 2


@pytest.mark.parametrize('multi_database', [CLIENTS], indirect=True)
def test_thread_safe_replace_one_upsert(multi_database):
    client, coll, imr = multi_database

    # upsert should happen exactly once since one now exists
    tups = [
        (coll, {'name': 'fake_bird'}, {'name': 'fake_bird', 'bird': 'bird1'}, True),
        (coll, {'name': 'fake_bird'}, {'name': 'fake_bird', 'bird': 'bird2'}, True)
    ]
    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(replace_one, tups)
    assert coll.count_documents({'bird': 'bird1'}) + \
           coll.count_documents({'bird': 'bird2'}) == 1

    assert coll.count_documents({}) == len(TEST_DOCS) + 1


@pytest.mark.parametrize('multi_database', [CLIENTS], indirect=True)
def test_thread_safe_delete_one_a(multi_database, tmpdir):
    client, coll, imr = multi_database

    filters = [{}, {}, {}]
    with ThreadPoolExecutor(max_workers=3) as executor:
        executor.map(coll.delete_one, filters)

    assert coll.count_documents({}) == len(TEST_DOCS) - 3


@pytest.mark.parametrize('multi_database', [CLIENTS], indirect=True)
def test_thread_safe_delete_one_b(multi_database, tmpdir):
    client, coll, imr = multi_database
    filters = [
        {'name': 'Secretarybird'},
        {'name': 'Secretarybird'},
        {'name': 'Secretarybird'}]
    with ThreadPoolExecutor(max_workers=3) as executor:
        executor.map(coll.delete_one, filters)
    assert coll.count_documents({}) == len(TEST_DOCS) - 1


@pytest.mark.parametrize('multi_database', [CLIENTS], indirect=True)
def test_thread_safe_delete_many_a(multi_database, tmpdir):
    client, coll, imr = multi_database

    filters = [{}, {}, {}]
    with ThreadPoolExecutor(max_workers=3) as executor:
        executor.map(coll.delete_many, filters)

    assert coll.count_documents({}) == 0


@pytest.mark.parametrize('multi_database', [CLIENTS], indirect=True)
def test_thread_safe_delete_many_b(multi_database, tmpdir):
    client, coll, imr = multi_database
    filters = [
        {'weight': {'$lt': 3}},
        {'weight': {'$lt': 3}},
        {'weight': {'$lt': 3}}
    ]
    with ThreadPoolExecutor(max_workers=3) as executor:
        executor.map(coll.delete_many, filters)
    assert coll.count_documents({}) == len([d for d in TEST_DOCS if not isinstance(d.get('weight'), Number) or d.get('weight') >= 3])


@pytest.mark.parametrize('empty_database', [CLIENTS], indirect=True)
def test_thread_safe_index(empty_database):
    client, coll = empty_database
    coll.create_index('weight')
    coll.create_index('kingdom')

    def io(doc):
        coll.insert_one(doc)

    def um(tup):
        filter, update = tup
        coll.update_many(filter, update)

    def do(f):
        coll.delete_one(f)

    lwg3 = len([d for d in TEST_DOCS if isinstance(d.get('weight'), Number) and d.get('weight') >= 3])
    lmammal = len([d for d in TEST_DOCS if d.get('kingdom') == 'mammal'])

    test_docs = list(TEST_DOCS)
    random.shuffle(test_docs)
    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(io, test_docs)

    assert coll.count_documents({}) == len(TEST_DOCS)
    assert coll.count_documents({'weight': {'$gte': 3}}) == lwg3

    tups = [
        ({'weight': {'$gte': 3}}, {'$set': {'weight': 5}}),
        ({'kingdom': 'mammal'}, {'$set': {'kingdom': 'fakemammal'}}),
    ]
    random.shuffle(tups)
    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(um, tups)

    assert coll.count_documents({}) == len(TEST_DOCS)
    assert coll.count_documents({'weight': {'$gte': 3}}) == lwg3
    assert coll.count_documents({'weight': 5}) == lwg3
    assert coll.count_documents({'kingdom': 'mammal'}) == 0
    assert coll.count_documents({'kingdom': 'fakemammal'}) == lmammal

    tups = [
        (coll, {'kingdom': 'fakemammal', 'weight': {'$ne': 5}}, {'kingdom': 'fm1'}),
        (coll, {'weight': 5, 'kingdom': {'$ne': 'fakemammal'}}, {'weight': -1}),
    ]
    random.shuffle(tups)
    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(replace_one, tups)

    assert coll.count_documents({}) == len(TEST_DOCS)
    assert coll.count_documents({'kingdom': 'fm1'}) == 1
    assert coll.count_documents({'weight': 5}) == lwg3 - 1
    assert coll.count_documents({'weight': -1}) == 1

    tups = [{'weight': 5} for _ in range(lwg3 - 1)]
    with ThreadPoolExecutor(max_workers=2) as executor:
        executor.map(do, tups)
    assert coll.count_documents({}) == len(TEST_DOCS) - len(tups)
    assert coll.count_documents({'weight': 5}) == 0
    assert coll.count_documents({'weight': {'$ne': 5}}) == len(TEST_DOCS) - lwg3 + 1