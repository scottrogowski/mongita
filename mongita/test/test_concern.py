import pytest

from mongita import errors, read_concern, write_concern
from mongita.test.util import CLIENTS, empty_database, mongita_test_dir


@pytest.mark.parametrize('empty_database', CLIENTS, indirect=True)
def test_read_write_concern(empty_database):
    """ These are mostly dummies """
    client, _ = empty_database
    assert isinstance(client.read_concern, read_concern.ReadConcern)
    assert isinstance(client.write_concern, write_concern.WriteConcern)
    assert client.read_concern.document == {}
    assert client.write_concern.document == {}

    coll = client.db.coll
    assert isinstance(coll.read_concern, read_concern.ReadConcern)
    assert isinstance(coll.write_concern, write_concern.WriteConcern)
    assert coll.read_concern.document == {}
    assert coll.write_concern.document == {}

    with pytest.raises(errors.MongitaNotImplementedError):
        read_concern.ReadConcern(level="majority")
    with pytest.raises(errors.MongitaNotImplementedError):
        write_concern.WriteConcern(w=3)


@pytest.mark.parametrize('empty_database', CLIENTS, indirect=True)
def test_with_options(empty_database):
    """ With option is a dummy for now """
    client, _ = empty_database
    coll = client.db.coll

    coll2 = coll.with_options(read_concern=read_concern.ReadConcern())
    assert coll.name == coll2.name
    assert coll.database == coll2.database

    with pytest.raises(errors.MongitaNotImplementedError):
        coll.with_options(codec_options="TEST")
