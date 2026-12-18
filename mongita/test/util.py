"""Utilities and other helpers for tests."""
import random
from datetime import datetime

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