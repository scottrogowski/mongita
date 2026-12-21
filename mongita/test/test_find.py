import pytest
import bson
import functools

from mongita import errors, cursor, collection, DESCENDING
from mongita.test.util import TEST_DOCS, CLIENTS, empty_database, single_database, multi_database, mongita_test_dir


@pytest.mark.parametrize('single_database', CLIENTS, indirect=True)
def test_count_documents_one(single_database):
    client, coll, ior = single_database
    with pytest.raises(TypeError):
        coll.count_documents()
    assert coll.count_documents({}) == 1
    assert coll.count_documents({'_id': ior.inserted_id}) == 1
    assert coll.count_documents({'_id': bson.ObjectId(str(ior.inserted_id))}) == 1
    assert coll.count_documents({'_id': 'abc'}) == 0
    assert coll.count_documents({'kingdom': 'mammal'}) == 1
    assert coll.count_documents({'kingdom': 'reptile'}) == 0
    assert coll.count_documents({'blah': 'blah'}) == 0


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_find_one(multi_database):
    client, coll, imr = multi_database
    with pytest.raises(errors.PyMongoError):
        coll.find_one(['hi'])
    with pytest.raises(errors.PyMongoError):
        coll.find_one({'weight': {'$bigger': 7}})
    with pytest.raises(errors.PyMongoError):
        coll.find_one({'weight': {'$bigger': 7}})
    with pytest.raises(errors.PyMongoError):
        coll.find_one({5: 'hi'})

    # comparison by dictionary is actually fine
    assert not coll.find_one({'weight': {'bigger': 7}})

    doc = coll.find_one()
    assert isinstance(doc, dict) #and not isinstance(doc, StorageObject)
    assert isinstance(doc['continents'], list)
    assert isinstance(doc['_id'], bson.objectid.ObjectId)
    del doc['_id']
    assert doc == [d for d in TEST_DOCS if d['name'] == doc['name']][0]

    doc = coll.find_one({'_id': imr.inserted_ids[1]})
    assert doc['name'] == 'Indian grey mongoose'
    assert doc['attrs']['colors'][0] == 'grey'
    assert doc['attrs']['species'].startswith('Herpestes')

    # nested find
    assert coll.find_one({'attrs.species': 'Homo sapien'})['name'] == 'Human'

    # sort
    assert coll.find_one({}, sort='name')['name'] == 'Honey Badger'
    assert coll.find_one({}, sort=[('name', DESCENDING)])['name'] == 'Secretarybird'

    # bson or str should both work for _id lookups
    doc = coll.find_one({'_id': str(imr.inserted_ids[1])})
    assert doc['name'] == 'Indian grey mongoose'

    doc = coll.find_one({'family': 'Herpestidae'})
    assert doc['name'] in ('Meercat', 'Indian grey mongoose')

    doc = coll.find_one({'family': 'matters'})
    assert doc is None

    doc = coll.find_one({'family': 'Herpestidae', 'weight': {'$lt': 1}})
    assert doc['name'] == 'Meercat'

    doc = coll.find_one({'family': 'Herpestidae', 'weight': {'$lt': 0}})
    assert not doc

    doc = coll.find_one({'family': 'Herpestidae', 'weight': {'$gt': 20}})
    assert not doc

    # _id must be string or ObjectId
    with pytest.raises(errors.PyMongoError):
        doc = coll.find_one({'_id': 5})

    doc = coll.find_one({'family': 'Herpestidae'}, sort=[('weight', -1)], skip=0)
    assert doc['name'] == 'Indian grey mongoose'

    doc = coll.find_one({'family': 'Herpestidae'}, sort=[('weight', -1)], skip=1)
    assert doc['name'] == 'Meercat'

    doc = coll.find_one({'family': 'Herpestidae'}, sort=[('weight', -1)], skip=2)
    assert not doc


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_find(multi_database):
    client, coll, imr = multi_database
    doc_cursor = coll.find()
    assert isinstance(doc_cursor, cursor.Cursor)
    docs = list(doc_cursor)
    assert len(docs) == len(TEST_DOCS)
    assert all(isinstance(doc, dict) for doc in docs)
    # assert all(not isinstance(doc, StorageObject) for doc in docs)
    assert all(isinstance(doc['_id'], bson.objectid.ObjectId) for doc in docs)
    docs = list(coll.find())

    doc_cursor = coll.find({'family': 'Herpestidae'})
    assert len(list(doc_cursor)) == 2
    assert all(doc['family'] == 'Herpestidae' for doc in doc_cursor)

    doc_cursor = coll.find({'family': 'Herpestidae', 'weight': {'$lt': 1}})
    assert len(list(doc_cursor)) == 1

    doc_cursor = coll.find({'family': 'Herpestidae', 'weight': {'$gt': 20}})
    assert len(list(doc_cursor)) == 0

    doc_cursor = coll.find({'family': 'Herpestidae', 'weight': {'$lt': 20}})
    assert len(list(doc_cursor)) == 2

    _sort_func = functools.partial(collection._sort_func, sort_key='weight')
    sorted_weight = [d.get('weight') for d in sorted(TEST_DOCS, key=_sort_func)]
    finds = list(coll.find({}, sort='weight', limit=3))
    assert [d.get('weight') for d in finds] == sorted_weight[:3]

    finds = list(coll.find({}, sort=[('weight', DESCENDING)], limit=3))
    assert [d.get('weight') for d in finds] == list(reversed(sorted_weight))[:3]

    # string limit
    with pytest.raises(TypeError):
        list(coll.find({}, sort=[('weight', DESCENDING)], limit='3'))

    # multiple ids
    finds = list(coll.find({'_id': {'$in': imr.inserted_ids + ['not_real_id']}}))
    assert len(finds) == len(TEST_DOCS)


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_find_in_list(multi_database):
    """Test for fix with find in list"""
    client, coll, imr = multi_database
    assert coll.count_documents({'continents': 'EA'}) == 4
    assert coll.find_one({'continents': 'NA'})['name'] == "Human"


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_find_in_index_list(multi_database):
    """Test for fix with find in list"""
    client, coll, imr = multi_database
    coll.create_index('continents')
    assert coll.count_documents({'continents': 'EA'}) == 4
    assert coll.find_one({'continents': 'NA'})['name'] == "Human"


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_filters(multi_database):
    client, coll, imr = multi_database
    with pytest.raises(errors.PyMongoError):
        coll.find({'kingdom': {'$bigger': 'bird'}})

    assert coll.count_documents({'weight': {'$eq': 4}}) == 1
    assert coll.count_documents({'weight': {'$ne': 4}}) == len(TEST_DOCS) - 1

    assert set(d['name'] for d in coll.find({'weight': {'$lt': 4}})) == \
           set(d['name'] for d in TEST_DOCS if isinstance(d.get('weight'), (int, float)) and d.get('weight') < 4)
    assert set(d['name'] for d in coll.find({'weight': {'$lte': 4}})) == \
           set(d['name'] for d in TEST_DOCS if isinstance(d.get('weight'), (int, float)) and d.get('weight') <= 4)
    assert set(d['name'] for d in coll.find({'weight': {'$gt': 4}})) == \
           set(d['name'] for d in TEST_DOCS if isinstance(d.get('weight'), (int, float)) and d.get('weight') > 4)
    assert set(d['name'] for d in coll.find({'weight': {'$gte': 4}})) == \
           set(d['name'] for d in TEST_DOCS if isinstance(d.get('weight'), (int, float)) and d.get('weight') >= 4)

    assert set(d['name'] for d in coll.find({'kingdom': {'$in': ['reptile', 'bird']}})) == \
           set(d['name'] for d in TEST_DOCS if d.get('kingdom') in ['reptile', 'bird'])
    assert set(d['name'] for d in coll.find({'kingdom': {'$nin': ['reptile', 'bird']}})) == \
           set(d['name'] for d in TEST_DOCS if d.get('kingdom') not in ['reptile', 'bird'])
    with pytest.raises(errors.PyMongoError):
        list(coll.find({'kingdom': {'$in': 'bird'}}))
    with pytest.raises(errors.PyMongoError):
        list(coll.find({'kingdom': {'$in': 5}}))
    with pytest.raises(errors.PyMongoError):
        list(coll.find({'kingdom': {'$in': None}}))
    with pytest.raises(errors.PyMongoError):
        list(coll.find({'kingdom': {'$nin': 'bird'}}))


@pytest.mark.parametrize("do_make_idx", (False, True))
@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_in_filter(multi_database, do_make_idx):
    # # From https://github.com/scottrogowski/mongita/issues/18
    client, coll, imr = multi_database
    if do_make_idx:
        coll.create_index("kingdom")
        coll.create_index("continents")

    assert coll.count_documents({'kingdom': {'$in': ['reptile', 'bird']}}) == 2
    assert coll.count_documents({'kingdom': {'$nin': ['reptile', 'bird']}}) == len(TEST_DOCS) - 2

    assert coll.count_documents({'continents': {'$in': ['EA', 'AF']}}) == \
        coll.count_documents({'continents': {'$ne': None}})
    assert set(d['name'] for d in coll.find({'continents': {'$in': ['NA', 'AF']}})) == \
        {'Meercat', 'Honey Badger', 'Secretarybird', 'Human'}
    assert set(d['name'] for d in coll.find({'continents': {'$in': ['SA']}})) == \
        {'Human'}
    assert coll.count_documents({'continents': {'$in': []}}) == 0

    assert coll.count_documents({'continents': {'$nin': ['EA', 'AF']}}) == 2
    assert coll.count_documents({'continents': {'$nin': ['NA', 'SA']}}) == len(TEST_DOCS) - 1
    assert set(d['name'] for d in coll.find({'continents': {'$nin': ['NA', 'AF']}})) == \
        {'Indian grey mongoose', 'King Cobra', 'Placeholder', 'Placeholder2'}
    assert coll.count_documents({'continents': {'$nin': ['SA']}}) == len(TEST_DOCS) - 1
    assert coll.count_documents({'continents': {'$nin': ['ABC']}}) == len(TEST_DOCS)
    assert coll.count_documents({'continents': {'$nin': []}}) == len(TEST_DOCS)


@pytest.mark.parametrize("do_make_idx", (False, True))
@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_filter_combos(multi_database, do_make_idx):
    # The code for combining multiple filters together is rather complicated
    # this checks that the filters are actually working as anticipated.
    client, coll, imr = multi_database
    if do_make_idx:
        coll.create_index("weight")
        coll.create_index("continents")
        coll.create_index("attrs.colors")

    # TODO human color is not a list. Does that make sense?
    assert coll.count_documents({'continents': {'$in': ['AF', 'NA'],
                                                '$nin': ['EA']}}) == 2
    assert coll.count_documents({'attrs.colors': {'$in': ['brown', 'grey'],
                                                    '$nin': ['black']}}) == 3
    assert coll.count_documents({'attrs.colors': {'$in': ['brown', 'grey'],
                                                    '$nin': ['black']},
                                    'weight': {'$gt': 2}}) == 1
    assert coll.count_documents({'attrs.colors': {'$in': ['brown', 'grey'],
                                                    '$nin': ['black']},
                                    'weight': {'$lt': 2}}) == 2
    assert coll.count_documents({'attrs.colors': {'$in': ['brown', 'grey'],
                                                    '$nin': ['black']},
                                    'weight': {'$eq': 1.4}}) == 1
    assert coll.count_documents({'attrs.colors': {'$in': ['brown', 'grey'],
                                                    '$nin': ['black']},
                                    'weight': {'$eq': 1.5}}) == 0
    assert coll.count_documents({'attrs.colors': {'$in': ['brown', 'grey'],
                                                    '$nin': ['black']},
                                    'weight': {'$ne': 1.4}}) == 2
    assert coll.count_documents({'attrs.colors': {'$in': ['brown', 'grey'],
                                                    '$nin': ['black']},
                                    'weight': {'$ne': 1.4,
                                            '$gt': 1}}) == 1
    assert coll.count_documents({'attrs.colors': {'$in': ['brown', 'grey'],
                                                    '$nin': ['black']},
                                    'weight': {'$lt': 1,
                                            '$ne': .75}}) == 0


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_limit(multi_database):
    client, coll, imr = multi_database
    with pytest.raises(TypeError):
        coll.find().limit(2.0)

    assert len(list(coll.find().limit(0))) == 0
    assert len(list(coll.find().limit(3))) == 3
    assert set(d['name'] for d in
               coll.find().sort('name').limit(2)) == set(['Honey Badger', 'Human'])
    assert set(d['name'] for d in
               coll.find().limit(2).sort('name')) == set(['Honey Badger', 'Human'])

    # limiting shouldn't happen after iteration has begun
    doc_cursor = coll.find()
    next(doc_cursor)
    with pytest.raises(errors.InvalidOperation):
        doc_cursor.limit(2)


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_skip(multi_database):
    client, coll, imr = multi_database
    with pytest.raises(TypeError):
        coll.find({}).skip(2.0)
    with pytest.raises(TypeError):
        coll.find({}).skip("2")
    with pytest.raises(ValueError):
        coll.find({}).skip(-1)
    with pytest.raises(TypeError):
        next(coll.find({}, skip=2.0))
    with pytest.raises(TypeError):
        next(coll.find({}, skip="2"))
    with pytest.raises(ValueError):
        next(coll.find({}, skip=-1))

    assert len(list(coll.find(skip=0))) == len(TEST_DOCS)
    assert len(list(coll.find(skip=3))) == len(TEST_DOCS) - 3
    assert len(list(coll.find(skip=3, limit=1))) == 1

    assert len(list(coll.find().skip(0))) == len(TEST_DOCS)
    assert len(list(coll.find().skip(3))) == len(TEST_DOCS) - 3
    assert len(list(coll.find().skip(3).limit(1))) == 1

    assert len(list(coll.find(skip=2).limit(2))) == 2
    assert len(list(coll.find(limit=3).skip(2))) == 3

    assert set(d['name'] for d in coll.find(skip=1).limit(1).sort('name')) == {'Human'}
    assert set(d['name'] for d in coll.find().sort('name').skip(2).limit(2)) == \
        {'Indian grey mongoose', 'King Cobra'}

    # skipping shouldn't happen after iteration has begun
    doc_cursor = coll.find()
    next(doc_cursor)
    with pytest.raises(errors.InvalidOperation):
        doc_cursor.skip(2)


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_distinct(multi_database):
    client, coll, imr = multi_database
    with pytest.raises(errors.PyMongoError):
        coll.distinct(5)
    dist = coll.distinct('name')
    assert isinstance(dist, list)
    assert set(dist) == set(d['name'] for d in TEST_DOCS)

    dist = coll.distinct('family')
    assert set(dist) == set(filter(None, [d.get('family') for d in TEST_DOCS]))

    dist = coll.distinct('family', {'kingdom': 'mammal'})
    assert set(dist) == set(d['family'] for d in TEST_DOCS if d.get('kingdom') == 'mammal')