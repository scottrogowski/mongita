from numbers import Number

import bson
import pytest

from mongita import errors, results
from mongita.test.util import TEST_DOCS, CLIENTS, empty_database, single_database, multi_database, mongita_test_dir


@pytest.mark.parametrize('single_database', CLIENTS, indirect=True)
def test_insert_one(single_database):
    client, coll, ior = single_database

    # document required
    with pytest.raises(TypeError):
        coll.insert_one()

    # kwarg support_alert
    with pytest.raises(errors.MongitaError):
        coll.insert_one({'doc': 'doc'}, bypass_document_validation=True)
    assert isinstance(ior, results.InsertOneResult)
    assert isinstance(repr(ior), str)
    assert isinstance(ior.inserted_id, bson.ObjectId)

    assert coll.count_documents({}) == 1
    assert coll.count_documents({'_id': ior.inserted_id}) == 1
    assert coll.find_one()['_id'] == ior.inserted_id

    td = dict(TEST_DOCS[1])
    td['_id'] = 'uniqlo'
    ior = coll.insert_one(td)
    assert ior.inserted_id == 'uniqlo'
    assert coll.count_documents({'_id': 'uniqlo'}) == 1
    assert coll.count_documents({}) == 2

    td = dict(TEST_DOCS[1])
    td['_id'] = bson.ObjectId()
    ior = coll.insert_one(td)
    assert ior.inserted_id == td['_id']
    assert coll.count_documents({'_id': td['_id']}) == 1
    assert coll.count_documents({}) == 3

    # already exists
    doc = coll.find_one()
    with pytest.raises(errors.PyMongoError):
        coll.insert_one(doc)


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_insert_many(multi_database):
    client, coll, imr = multi_database
    with pytest.raises(TypeError):
        coll.insert_many()
    with pytest.raises(errors.PyMongoError):
        coll.insert_many({'doc': 'doc'})
    assert isinstance(imr, results.InsertManyResult)
    assert isinstance(repr(imr), str)
    assert len(imr.inserted_ids) == len(TEST_DOCS)
    assert all(isinstance(_id, bson.ObjectId) for _id in imr.inserted_ids)
    assert coll.count_documents({}) == len(TEST_DOCS)
    assert coll.count_documents({'_id': imr.inserted_ids[0]}) == 1
    assert coll.count_documents({'_id': {'$in': imr.inserted_ids}}) == len(TEST_DOCS)

    # Bad docs don't trigger. Ordered continues after errors
    coll.insert_one({'_id': 'id0'})
    with pytest.raises(errors.PyMongoError):
        imr = coll.insert_many([{'reason': 'duplicateid', '_id': 'id0'},
                                {'reason': 'ok', '_id': 'id1'}])
    assert not coll.find_one({'_id': 'id1'})
    with pytest.raises(errors.PyMongoError):
        imr = coll.insert_many([{'reason': 'duplicateid', '_id': 'id0'},
                                {'reason': 'ok', '_id': 'id2'}], ordered=False)
    assert coll.find_one({'_id': 'id2'})


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_replace_one(multi_database):
    client, coll, imr = multi_database
    with pytest.raises(TypeError):
        coll.replace_one()
    with pytest.raises(TypeError):
        coll.replace_one({'_id': 'a'})

    doc = coll.find_one({'name': TEST_DOCS[0]['name']})
    assert doc['name'] == TEST_DOCS[0]['name']
    assert '_id' not in TEST_DOCS[1]
    ur = coll.replace_one({'_id': doc['_id']}, TEST_DOCS[1])
    assert '_id' not in TEST_DOCS[1]
    assert isinstance(ur, results.UpdateResult)
    assert coll.count_documents({'name': 'Indian grey mongoose'}) == 2

    coll.replace_one({'name': 'Indian grey mongoose'}, TEST_DOCS[2])
    assert coll.count_documents({'name': 'Indian grey mongoose'}) == 1
    assert coll.count_documents({'name': 'Honey Badger'}) == 2

    assert set(imr.inserted_ids) == set([d['_id'] for d in coll.find()])

    ur = coll.replace_one({'name': 'Fake Mongoose'},
                          {'name': 'Fake Mongoose', 'weight': 5},
                          upsert=True)
    assert ur.matched_count == 0
    assert ur.modified_count == 1
    assert ur.upserted_id and isinstance(ur.upserted_id, bson.ObjectId)
    assert coll.count_documents({'name': 'Fake Mongoose'}) == 1

    # upsert an existing document
    fake_mongoose = coll.find_one({'name': 'Fake Mongoose'})
    assert fake_mongoose
    with pytest.raises(errors.PyMongoError):
        ur = coll.replace_one({'name': 'Other mongoose'},
                              fake_mongoose,
                              upsert=True)

    # upsert a non-existent document, with a provided ID
    coll.replace_one({'_id': 'id_from_filter'}, {'key': 'value'}, upsert=True)
    assert coll.count_documents({'_id': 'id_from_filter'}) == 1

    # fail gracefully
    assert not coll.find_one({'name': 'not exists'})
    ur = coll.replace_one({'name': 'not exists'}, {'kingdom': 'fake kingdom'})
    assert ur.matched_count == 0
    assert ur.modified_count == 0


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_update_one(multi_database):
    client, coll, imr = multi_database
    with pytest.raises(errors.PyMongoError):
        coll.update_one({}, {}, upsert=True)
    with pytest.raises(errors.PyMongoError):
        coll.update_one({}, {'name': 'Mongooose'})
    with pytest.raises(errors.PyMongoError):
        coll.update_one({}, ['name', 'Mongooose'])
    with pytest.raises(errors.PyMongoError):
        coll.update_one({}, {'$set': ['name', 'Mongooose']})
    with pytest.raises(errors.MongitaNotImplementedError):
        coll.update_one({}, {'$unset': ['name', '']})

    ur = coll.update_one({'name': 'Meercat'}, {'$set': {'name': 'Mongooose'}})
    assert isinstance(ur, results.UpdateResult)
    assert isinstance(repr(ur), str)
    assert ur.matched_count == 1
    assert ur.modified_count == 1
    assert ur.upserted_id is None
    assert coll.find_one({'name': 'Mongooose'})
    assert isinstance(imr.inserted_ids[0], bson.ObjectId)

    ur = coll.update_one({'kingdom': 'bird'}, {'$set': {'name': 'Pidgeotto'}})
    assert ur.matched_count == 1
    assert ur.modified_count == 1
    pidgeotto = coll.find_one({'kingdom': 'bird'})
    assert pidgeotto['name'] == 'Pidgeotto'

    ur = coll.update_one({'kingdom': 'bird'}, {'$set': {'kingdom': 'reptile'}})
    assert ur.matched_count == 1
    assert ur.modified_count == 1
    assert coll.find_one({'kingdom': 'bird'}) is None
    assert coll.count_documents({'kingdom': 'reptile'}) == 2
    pidgeotto2 = coll.find_one({'name': 'Pidgeotto'})
    assert pidgeotto2.get('kingdom') == 'reptile'
    assert pidgeotto2['_id'] == pidgeotto['_id']

    tmp_doc_cnt = coll.count_documents({'kingdom': 'mammal', 'name': {'$ne': 'Mongooose'}})
    ur = coll.update_one({'kingdom': 'mammal', 'name': {'$ne': 'Mongooose'}}, {'$set': {'kingdom': 'reptile'}})
    assert ur.matched_count == tmp_doc_cnt
    assert ur.modified_count == 1
    assert coll.count_documents({'kingdom': 'reptile'}) == 3

    mongoose = coll.find_one({'name': 'Mongooose'})
    mongoose_before_weight = mongoose.get('weight')
    ur = coll.update_one({'name': 'Mongooose'}, {'$inc': {'weight': -1}})
    assert ur.matched_count == 1
    assert ur.modified_count == 1
    mongoose = coll.find_one({'name': 'Mongooose'})
    assert mongoose.get('weight') == mongoose_before_weight - 1

    ur = coll.update_one({'name': 'fake'}, {'$set': {'name': 'Mngse'}})
    assert ur.matched_count == 0
    assert ur.modified_count == 0
    assert not coll.count_documents({'name': 'Mngse'})

    # corner case updating ids must be strings
    coll.update_one({'name': 'fake'}, {'$set': {'_id': 'uniqlo'}})
    coll.update_one({'name': 'fake'}, {'$set': {'_id': bson.ObjectId()}})
    with pytest.raises(errors.PyMongoError):
        coll.update_one({'name': 'fake'}, {'$set': {'_id': 5}})
    with pytest.raises(errors.PyMongoError):
        coll.update_one({'name': 'fake'}, {'$set': {'_id': 5}})


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_update_many(multi_database):
    client, coll, imr = multi_database
    with pytest.raises(errors.PyMongoError):
        coll.update_many({}, {}, upsert=True)
    with pytest.raises(errors.PyMongoError):
        coll.update_many({}, {'name': 'Mongooose'})

    ur = coll.update_many({}, {'$set': {'name': 'Mongooose'}})
    assert ur.matched_count == len(TEST_DOCS)
    assert ur.modified_count == len(TEST_DOCS)
    assert ur.upserted_id is None

    assert coll.distinct('name') == ['Mongooose']
    assert set(d['name'] for d in coll.find({})) == {'Mongooose'}
    assert coll.count_documents({'name': 'Mongooose'}) == len(TEST_DOCS)

    ur = coll.update_many({'kingdom': {'$in': ['reptile', 'bird', 'cat']}},
                          {'$set': {'kingdom': 'mammal'}})
    assert ur.matched_count == 3
    assert ur.modified_count == 3
    assert coll.distinct('kingdom') == ['mammal']

    ur = coll.update_many({'weight': {'$lt': 4}},
                          {'$inc': {'weight': 1}})
    assert set(d.get('weight') for d in coll.find({})) == \
           set(d['weight'] + 1 if isinstance(d.get('weight'), Number) and d.get('weight') < 4 else d.get('weight') for d in TEST_DOCS)


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_push(multi_database):
    client, coll, imr = multi_database
    assert len(coll.find_one({"name": "Meercat"})["continents"]) == 1
    coll.update_one({"name": "Meercat"}, {"$push": {"continents": "foobar"}})
    new_meercat_continents = coll.find_one({"name": "Meercat"})["continents"]
    assert len(new_meercat_continents) == 2
    assert new_meercat_continents == ["AF", "foobar"]

    coll.update_one({"name": "Meercat"}, {"$push": {"nicknames": "slayer"}})
    meercat_nicknames = coll.find_one({"name": "Meercat"})["nicknames"]
    assert type(meercat_nicknames) == list
    assert len(meercat_nicknames) == 1
    assert meercat_nicknames == ['slayer']

    coll.update_one({"name": "Meercat"}, {"$push": {"nicknames": "murderhouse"}})
    meercat_nicknames = coll.find_one({"name": "Meercat"})["nicknames"]
    assert type(meercat_nicknames) == list
    assert meercat_nicknames == ['slayer', 'murderhouse']

    with pytest.raises(errors.MongitaError):
        coll.update_one({"name": "Meercat"}, {"$push": {"name": "murderhouse"}})


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_inc_non_num(multi_database):
    client, coll, imr = multi_database

    with pytest.raises(errors.MongitaError):
        coll.update_one({}, {"$inc": {"name": 10}})

    with pytest.raises(errors.MongitaError):
        coll.update_one({}, {"$inc": {"weight": "10"}})