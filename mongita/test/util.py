"""Utilities and other helpers for tests."""
import random
from datetime import datetime
import pytest
import shutil

import pymongo

from mongita import MongitaClientDisk, MongitaClientMemory

# Fix random seed for repeatability.
random.seed(42)

TEST_DOCS = [
    {
        'name': 'Meercat',
        'family': 'Herpestidae',
        'kingdom': 'mammal',
        'spotted': datetime(1994, 4, 23),
        'weight': 0.75,
        'val': random.random(),
        'continents': ['AF'],
        'attrs': {
            'colors': ['brown'],
            'species': 'Suricata suricatta'
        }
    },
    {
        'name': 'Indian grey mongoose',
        'family': 'Herpestidae',
        'kingdom': 'mammal',
        'spotted': datetime(2003, 12, 1),
        'weight': 1.4,
        'val': random.random(),
        'continents': ['EA'],
        'attrs': {
            'colors': ['grey'],
            'species': 'Herpestes edwardsii'
        }
    },
    {
        'name': 'Honey Badger',
        'family': 'Mustelidae',
        'kingdom': 'mammal',
        'spotted': datetime(1987, 2, 13),
        'weight': 10.0,
        'val': random.random(),
        'continents': ['EA', 'AF'],
        'attrs': {
            'colors': ['grey', 'black'],
            'species': 'Mellivora capensis'
        }
    },
    {
        'name': 'King Cobra',
        'family': 'Elapidae',
        'kingdom': 'reptile',
        'spotted': datetime(1997, 2, 22),
        'weight': 6.0,
        'val': random.random(),
        'continents': ['EA'],
        'attrs': {
            'colors': ['black', 'grey'],
            'species': 'Ophiophagus hannah'
        }
    },
    {
        'name': 'Secretarybird',
        'family': 'Sagittariidae',
        'kingdom': 'bird',
        'spotted': datetime(1992, 7, 3),
        'weight': 4.0,
        'val': random.random(),
        'continents': ['AF'],
        'attrs': {
            'colors': ['white', 'black'],
            'species': 'Sagittarius serpentarius'
        }
    },
    {
        'name': 'Human',
        'family': 'Hominidae',
        'kingdom': 'mammal',
        'spotted': datetime(2021, 3, 25),
        'weight': 70.0,
        'val': random.random(),
        'continents': ['NA', 'SA', 'EA', 'AF'],
        'attrs': {
            'colors': 'brown',
            'species': 'Homo sapien'
        }
    },
    {
        'name': 'Placeholder',
        'spotted': datetime(2021, 3, 25),
    },
    {
        'name': 'Placeholder2',
        'spotted': datetime(2021, 3, 25),
        'weight': 'catweight',
        'kingdom': 'cat',
    },
]


# Fixtures and setup functions.
@pytest.fixture
def mongita_test_dir(tmpdir):
    return tmpdir

def get_client(client_class, pth):
    if client_class == MongitaClientMemory:
        client = client_class()
    else:
        client = client_class(pth)

    coll = client.db.snake_hunter
    return client, coll

@pytest.fixture
def empty_database(request, mongita_test_dir):
    client, coll = get_client(request.param[0], mongita_test_dir)
    assert coll.count_documents({}) == 0
    return client, coll

@pytest.fixture
def single_database(request, mongita_test_dir):
    client, coll = get_client(request.param[0], mongita_test_dir)
    ior = coll.insert_one(TEST_DOCS[0])
    assert '_id' not in TEST_DOCS[0]
    return client, coll, ior

@pytest.fixture
def multi_database(request, mongita_test_dir):
    client, coll = get_client(request.param[0], mongita_test_dir)
    imr = coll.insert_many(TEST_DOCS)
    assert not any(['_id' in d for d in TEST_DOCS])
    return client, coll, imr


CLIENTS = (MongitaClientMemory, MongitaClientDisk)


def clear_pymongo():
    pymongo.MongoClient().drop_database('mongita_test')

# LEGACY
def setup_one(client_class, tmpdir):
    shutil.rmtree(tmpdir, ignore_errors = True)
    tmpdir.mkdir()
    client, coll = get_client(client_class, tmpdir)
    ior = coll.insert_one(TEST_DOCS[0])
    assert '_id' not in TEST_DOCS[0]
    return client, coll, ior

# LEGACY
def setup_many(client_class, tmpdir):
    shutil.rmtree(tmpdir, ignore_errors = True)
    tmpdir.mkdir()
    client, coll = get_client(client_class, tmpdir)
    coll = client.db.snake_hunter
    imr = coll.insert_many(TEST_DOCS)
    assert not any(['_id' in d for d in TEST_DOCS])
    return client, coll, imr
