"""Offline tests of conversion semantics and complete ArcGIS retrieval."""
from copy import deepcopy
from pathlib import Path

import pytest

from scripts import arcgis_to_openindexmap as oim


@pytest.fixture
def config():
    return oim.read_json(Path(__file__).parents[1] / 'config/isgs_openindexmap.json')


def collection(scan='YES', flown='1927090?'):
    return {'type': 'FeatureCollection', 'features': [{
        'type': 'Feature', 'id': 7,
        'geometry': {'type': 'Point', 'coordinates': [-91.1, 40.9]},
        'properties': {'OBJECTID': 7, 'IMAGE_SCAN': scan, 'FILE_NAME': 'UMR7',
                       'EXPOSURE': '007', 'POOL': '19', 'SCALE': '1:13200',
                       'DATE_FLOWN': flown, 'NOTES': ' ', 'FLT_ELEV': '11000',
                       'IMAGE_SRC': 'USACE_RI',
                       'JPG_URL': 'https://example.org/7.jpg',
                       'TIF_URL': 'https://example.org/7.tif',
                       'MrSID_URL': 'https://example.org/7.sid'},
    }]}


def test_standard_properties_and_source_preservation(config):
    source = collection()
    before = deepcopy(source)
    result = oim.convert_collection(source, config)
    p = result['features'][0]['properties']
    assert source == before
    assert result['features'][0]['geometry'] == source['features'][0]['geometry']
    assert not p.keys() & source['features'][0]['properties'].keys()
    assert p['label'] == '007' and p['labelAlt'] == p['fileName'] == p['sheetId'] == 'UMR7'
    assert p['location'] == ['Mississippi River', 'Pool 19']
    assert p['date'] == '1927-09' and '1927090?' in p['note']
    assert '11000' in p['note']
    assert p['download'].endswith('.tif') and p['digHold'].endswith('.jpg')
    assert p['thumbUrl'] == p['digHold']
    assert p['photomos'] is False and p['available'] is True
    assert p['color'] == 'Black and white' and p['rectificn'] == 'Not georeferenced'
    assert 'physHold' not in p
    oim.validate_collection(result, source, 1, config)


def test_unscanned_does_not_claim_download_or_absence_of_holdings(config):
    source = collection('NO', 'unknown')
    source['features'][0]['properties'].update(FILE_NAME='no file', NOTES='missing')
    result = oim.convert_collection(source, config)
    p = result['features'][0]['properties']
    assert p['label'] == '007'
    assert not {'download', 'digHold', 'thumbUrl', 'available', 'date', 'fileName', 'physHold'} & p.keys()
    assert 'Not digitized' in p['note'] and 'missing' in p['note'] and 'unknown' in p['note']
    # Even contradictory raw URLs stay exclusively in the original collection.
    assert 'TIF_URL' not in p
    assert source['features'][0]['properties']['TIF_URL'].endswith('.tif')


def test_confirmed_physical_holdings_allow_available_without_digital(config):
    source = collection('NO')
    config['confirmed_physical_sources'] = {'USACE_RI': 'Confirmed physical print at USACE Rock Island'}
    p = oim.convert_collection(source, config)['features'][0]['properties']
    assert p['physHold'] == config['confirmed_physical_sources']['USACE_RI']
    assert p['available'] is True and 'download' not in p


@pytest.mark.parametrize('props', [
    {'photomos': 'false'}, {'location': 'Mississippi River'}, {'location': [' ']},
    {'OBJECTID': 1}, {'note': ' '}, {'date': None}, {'available': 0},
])
def test_strict_standard_names_types_and_no_empty_values(props):
    with pytest.raises(ValueError):
        oim.validate_properties(props)


@pytest.mark.parametrize('source,expected', [
    ('1927090?', '1927-09'), ('19270827', '1927-08-27'), ('1927', '1927'),
    ('unknown', None), ('19270230', None), ('1927130?', None), ('NA', None),
    ('1927-02-30', None), ('1927-08', '1927-08'),
])
def test_dates(source, expected):
    assert oim.normalize_date(source) == expected


def test_validation_rejects_changed_coordinates_and_counts(config):
    source = collection()
    result = oim.convert_collection(source, config)
    with pytest.raises(ValueError, match='count'):
        oim.validate_collection(result, source, 2, config)
    result['features'][0]['geometry']['coordinates'][0] = 91.1
    with pytest.raises(ValueError, match='geometry'):
        oim.validate_collection(result, source, 1, config)


def test_custom_crosswalk_and_unknown_scan(config):
    source = collection('MAYBE')
    raw = source['features'][0]['properties']
    raw['FRAME_ID'] = raw.pop('FILE_NAME')
    config['field_crosswalk']['label'] = 'FRAME_ID'
    config['field_crosswalk']['fileName'] = 'FRAME_ID'
    result = oim.convert_collection(source, config)
    p = result['features'][0]['properties']
    assert p['fileName'] == 'UMR7' and 'FRAME_ID' not in p
    assert 'digitized' not in p and 'available' not in p
    oim.validate_collection(result, source, 1, config)


def test_id_batches_split_on_transfer_limit_and_detect_omissions(monkeypatch):
    calls = []

    def request(url, params):
        calls.append(params)
        if not url.endswith('/query'):
            return {'geometryType': 'esriGeometryPoint', 'maxRecordCount': 2}
        if 'returnCountOnly' in params:
            return {'count': 3}
        if 'returnIdsOnly' in params:
            return {'objectIdFieldName': 'OBJECTID', 'objectIds': [3, 1, 2]}
        assert params['outSR'] == '4326' and params['outFields'] == '*'
        ids = [int(v) for v in params['objectIds'].split(',')]
        if len(ids) > 1:
            return {'exceededTransferLimit': True}
        return {'type': 'FeatureCollection', 'features': [
            {'properties': {'OBJECTID': i}} for i in ids]}

    monkeypatch.setattr(oim, 'request_json', request)
    source, _, count = oim.fetch_layer('https://example.org/MapServer/0', 2)
    assert count == 3
    assert [f['properties']['OBJECTID'] for f in source['features']] == [1, 2, 3]
    assert len([p for p in calls if 'objectIds' in p]) == 4

    def incomplete(url, params):
        if params.get('f') == 'geojson':
            return {'type': 'FeatureCollection', 'features': []}
        return request(url, params)

    monkeypatch.setattr(oim, 'request_json', incomplete)
    with pytest.raises(ValueError, match='Incomplete'):
        oim.fetch_layer('https://example.org/MapServer/0', 2)
