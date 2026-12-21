import copy
import os
import shutil

import pytest

from mongita.test.util import TEST_DOCS, CLIENTS, empty_database, single_database, multi_database, setup_one, setup_many, get_client, mongita_test_dir


@pytest.mark.parametrize("client_class", CLIENTS)
def test_no_leak(client_class, tmpdir):
    # Test that modifying documents by various means after insert/retrieval doesn't
    # impact what is stored

    def fresh_coll():
        shutil.rmtree(tmpdir)
        assert not os.path.exists(tmpdir)
        tmpdir.mkdir()
        client, _ = get_client(client_class, tmpdir)
        coll = client.db.snake_hunter
        return client, coll

    def docs_eq(doc_a, doc_b):
        doc_a = copy.deepcopy(doc_a)
        doc_b = copy.deepcopy(doc_b)
        doc_a.pop('_id', None)
        doc_b.pop('_id', None)
        return doc_a == doc_b

    def mod_doc_local(doc):
        doc['test'] = 'test'
        doc['name'] = 'test'
        doc['weight'] = 0
        doc['continents'].append('test')
        doc['attrs']['colors'] = ['test', 'test2']
        doc['attrs']['species'] = 'test'

    # change local for Insert / find_one
    _, coll = fresh_coll()
    one_doc = copy.deepcopy(TEST_DOCS[0])
    coll.insert_one(one_doc)
    mod_doc_local(one_doc)
    db_doc = coll.find_one({})
    assert docs_eq(db_doc, TEST_DOCS[0])
    mod_doc_local(db_doc)
    db_doc_2 = coll.find_one({})
    assert docs_eq(db_doc_2, TEST_DOCS[0])

    # change local for replace_one / find_one
    one_doc = copy.deepcopy(TEST_DOCS[1])
    coll.replace_one({}, one_doc)
    mod_doc_local(one_doc)
    db_doc = coll.find_one({})
    assert docs_eq(db_doc, TEST_DOCS[1])
    mod_doc_local(db_doc)
    db_doc_2 = coll.find_one({})
    assert docs_eq(db_doc_2, TEST_DOCS[1])

    # change local for insert_many / find_many
    _, coll = fresh_coll()
    one_doc = copy.deepcopy(TEST_DOCS[0])
    coll.insert_many(TEST_DOCS)
    mod_doc_local(one_doc)
    db_docs = list(coll.find({}))
    assert docs_eq(db_docs[0], TEST_DOCS[0])
    mod_doc_local(db_docs[0])
    db_docs_2 = list(coll.find({}))
    assert docs_eq(db_docs_2[0], TEST_DOCS[0])

    # change db for update_one / find_one
    _, coll = fresh_coll()
    one_doc = copy.deepcopy(TEST_DOCS[0])
    coll.insert_one(one_doc)
    uor = coll.update_one({}, {
        '$set': {'name': 'test'},
        '$inc': {'weight': 1},
        '$push': {'continents': 'test'}})
    assert uor.modified_count == 1
    assert docs_eq(one_doc, TEST_DOCS[0])

    _, coll = fresh_coll()
    test_docs = copy.deepcopy(TEST_DOCS[:6])
    coll.insert_many(test_docs)
    umr = coll.update_many({}, {
        '$set': {'name': 'test'},
        '$inc': {'weight': 1},
        '$push': {'continents': 'test'}})
    assert umr.modified_count == 6
    assert docs_eq(test_docs[0], TEST_DOCS[0])


def check_leak(coll):
    array_field = "continents"
    push_value = "foobar"
    array_initial = coll.find_one({})[array_field]

    coll.update_one({}, {"$push": {array_field: push_value}})

    array_final = coll.find_one({})[array_field]

    assert len(array_final) == len(array_initial) + 1
    assert array_final == [*array_initial, push_value]


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_no_leak_push_insert_many(multi_database):
    db, coll, _= multi_database
    check_leak(coll)


@pytest.mark.parametrize('single_database', CLIENTS, indirect=True)
def test_no_leak_push_insert_one(single_database):
    db, coll, _= single_database
    check_leak(coll)


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_no_leak_push_replace_one(multi_database):
    db, coll, _= multi_database
    coll.replace_one({"name": "Meercat"}, coll.find_one({"name": "Human"}))
    check_leak(coll)


# @pytest.mark.parametrize("client_class", CLIENTS)
# def test_no_leak_push(client_class, tmpdir):
#     # adresses leak found in by https://github.com/scottrogowski/mongita/pull/16
#     def insert_many():
#         client, coll, imr = setup_many(client_class, tmpdir)
#         return coll

#     def insert_one():
#         client, coll, imr = setup_one(client_class, tmpdir)
#         return coll

#     def replace_one():
#         client, coll, imr = setup_many(client_class, tmpdir)
#         coll.replace_one({"name": "Meercat"}, coll.find_one({"name": "Human"}))
#         return coll

#     for new_doc_gen in (insert_many, insert_one, replace_one):
#         coll = new_doc_gen()
#         array_field = "continents"
#         push_value = "foobar"
#         array_initial = coll.find_one({})[array_field]

#         coll.update_one({}, {"$push": {array_field: push_value}})

#         array_final = coll.find_one({})[array_field]

#         assert len(array_final) == len(array_initial) + 1
#         assert array_final == [*array_initial, push_value]