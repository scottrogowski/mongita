import pytest

from mongita import ASCENDING, DESCENDING, errors, cursor
from mongita.test.util import CLIENTS, multi_database, mongita_test_dir


@pytest.mark.parametrize('multi_database', CLIENTS, indirect=True)
def test_cursor(multi_database):
    client, coll, imr = multi_database
    doc_cursor = coll.find()

    with pytest.raises(errors.MongitaNotImplementedError):
        doc_cursor.allow_disk_use()
    with pytest.raises(errors.MongitaNotImplementedError):
        doc_cursor.count()
    with pytest.raises(AttributeError):
        doc_cursor.made_up_method()

    # this should be implemented soonish
    with pytest.raises(errors.MongitaNotImplementedError):
        doc_cursor[0]

    assert isinstance(doc_cursor, cursor.Cursor)
    assert len(list(doc_cursor))
    assert not len(list(doc_cursor))  # cursor must be exhaused after one call

    # not asc or desc
    with pytest.raises(errors.PyMongoError):
        list(coll.find().sort('weight', 2))

    # pass in a string
    with pytest.raises(errors.PyMongoError):
        list(coll.find().sort('weight', "ASCENDING"))

    sorted_docs = list(coll.find().sort('weight'))
    assert sorted_docs[0]['name'] == 'Placeholder'
    assert sorted_docs[1]['name'] == 'Meercat'
    assert sorted_docs[-2]['name'] == 'Human'
    assert sorted_docs[-1]['name'] == 'Placeholder2'

    sorted_docs = list(coll.find().sort('weight', ASCENDING))
    assert sorted_docs[0]['name'] == 'Placeholder'
    assert sorted_docs[1]['name'] == 'Meercat'
    assert sorted_docs[-2]['name'] == 'Human'
    assert sorted_docs[-1]['name'] == 'Placeholder2'

    sorted_docs = list(coll.find().sort('weight', DESCENDING))
    assert sorted_docs[0]['name'] == 'Placeholder2'
    assert sorted_docs[1]['name'] == 'Human'
    assert sorted_docs[-2]['name'] == 'Meercat'
    assert sorted_docs[-1]['name'] == 'Placeholder'

    sorted_docs = list(coll.find().sort('name', DESCENDING))
    assert sorted_docs[0]['name'] == 'Secretarybird'
    assert sorted_docs[-1]['name'] == 'Honey Badger'

    sorted_docs = list(coll.find().sort([('name', ASCENDING)]))
    assert sorted_docs[0]['name'] == 'Honey Badger'
    assert sorted_docs[-1]['name'] == 'Secretarybird'

    sorted_docs = list(coll.find().sort([('name', ASCENDING)]))
    assert sorted_docs[0]['name'] == 'Honey Badger'
    assert sorted_docs[-1]['name'] == 'Secretarybird'

    sorted_docs = list(coll.find().sort([('kingdom', ASCENDING),
                                         ('weight', DESCENDING)]))
    assert sorted_docs[0].get('kingdom') == None
    assert sorted_docs[1].get('kingdom') == 'bird'
    assert sorted_docs[-1].get('kingdom') == 'reptile'
    assert sorted_docs[2].get('kingdom') == 'cat'
    assert sorted_docs[3].get('kingdom') == 'mammal'
    assert sorted_docs[3]['name'] == 'Human'
    assert sorted_docs[-2].get('kingdom') == 'mammal'
    assert sorted_docs[-2]['name'] == 'Meercat'

    sorted_docs = list(coll.find().sort([('kingdom', DESCENDING),
                                         ('weight', ASCENDING)]))
    assert sorted_docs[0].get('kingdom') == 'reptile'
    assert sorted_docs[-2].get('kingdom') == 'bird'
    assert sorted_docs[-1].get('kingdom') == None
    assert sorted_docs[1].get('kingdom') == 'mammal'
    assert sorted_docs[1]['name'] == 'Meercat'
    assert sorted_docs[-4].get('kingdom') == 'mammal'
    assert sorted_docs[-4]['name'] == 'Human'

    # next should would as expected
    doc_cursor = coll.find().sort('name')
    assert next(doc_cursor)['name'] == 'Honey Badger'
    assert next(doc_cursor)['name'] == 'Human'
    assert doc_cursor.next()['name'] == 'Indian grey mongoose'

    # clone should reset
    doc_cursor = doc_cursor.clone()
    assert next(doc_cursor)['name'] == 'Honey Badger'
    assert next(doc_cursor)['name'] == 'Human'
    assert doc_cursor.next()['name'] == 'Indian grey mongoose'

    # sorting shouldn't happen after iteration has begun
    with pytest.raises(errors.InvalidOperation):
        doc_cursor.sort('kingdom')

    # test bad format
    with pytest.raises(errors.PyMongoError):
        coll.find().sort([(ASCENDING, 'kingdom')])

    # test close
    doc_cursor.close()
    with pytest.raises(StopIteration):
        next(doc_cursor)