"""Replay two harvest revisions and compare their saved landing-page distributions."""

import csv
import hashlib
import json
import re
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import yaml


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
OLD, NEW = '48e8fac', '0682f7a'
FEED = ROOT / 'sample_data/ClarkCoWa-HubDCAT-12-1-26.json'
CONTOURS = '287b21e239074aa3b9f898e49d724f5e_6'


def revision_file(revision, path):
    return subprocess.check_output(['git', 'show', f'{revision}:{path}'], cwd=ROOT)


def extract(revision, feed):
    path = 'harvesters/arcgis.py'
    source = revision_file(revision, path)
    namespace = {'__name__': f'arcgis_{revision}'}
    exec(compile(source, f'{revision}:{path}', 'exec'), namespace)
    if revision == NEW:
        helper = 'utils/arcgis_parent_context.py'
        exec(compile(revision_file(revision, helper), f'{revision}:{helper}', 'exec'), namespace)

    config = yaml.safe_load(revision_file(revision, 'config/arcgis.yaml'))
    harvester = namespace['ArcGISHarvester'](config)
    rows = harvester.flatten([{'workflow': {}, 'fetched_catalog': json.loads(feed)}])
    extracted = namespace['arcgis_parse_identifiers'](harvester.build_dataframe(rows))
    fields = ['ID', 'information', 'featureService', 'mapService', 'imageService', 'tileService']
    return Counter(extracted[fields].itertuples(index=False, name=None))


def landing_pages(date):
    pages = defaultdict(set)
    services = defaultdict(set)
    path = ROOT / 'outputs' / f'{date}_arcgis_distributions.csv'
    with path.open(encoding='utf-8-sig', newline='') as handle:
        for row in csv.DictReader(handle):
            record_id, kind, url = (row[k] for k in ('friendlier_id', 'reference_type', 'distribution_url'))
            if kind == 'documentation_external':
                pages[record_id].add(url)
            if kind in {'arcgis_feature_layer', 'arcgis_dynamic_map_layer'}:
                services[record_id].add(url)
    return pages, services


def is_dataset(url):
    return urlsplit(url).path.startswith('/datasets/')


def is_item_map(url, item_id):
    parsed = urlsplit(url)
    return (parsed.path.rstrip('/').lower() == f'/maps/{item_id.lower()}'
            and not {'sublayer', 'layer', 'layers'} & parse_qs(parsed.query).keys())


def compare_landing_pages():
    older, previous_services = landing_pages('2026-11-17')
    newer, current_services = landing_pages('2026-11-29')
    common = older.keys() & newer.keys()
    layered = {key for key in common if re.fullmatch(r'[\da-f]{32}_\d+', key, re.I)}
    candidates = {key for key in layered if any(map(is_dataset, older[key]))}
    moved = {key for key in candidates
             if any(is_item_map(url, key.split('_')[0]) for url in newer[key])
             and not any(map(is_dataset, newer[key]))}
    disappeared = {key for key in older.keys() - newer.keys()
                   if re.fullmatch(r'[\da-f]{32}_\d+', key, re.I)}
    bare = {key for key in disappeared if any(map(is_dataset, older[key]))
            and key.split('_')[0] not in older
            and any(is_item_map(url, key.split('_')[0]) for url in newer.get(key.split('_')[0], []))}
    layer = re.compile(r'^(.*?/(?:FeatureServer|MapServer))/+\d+/?([?#].*)?$', re.I)
    lost_service_layer = {key for key in moved for url in previous_services.get(key, [])
                          if (match := layer.fullmatch(url))
                          and match[1] + (match[2] or '') in current_services.get(key, [])}
    changed = {key for key in common if older[key] != newer[key]}
    canonical_datasets = {key for key in changed for url in newer[key]
                          if urlsplit(url).path.lower() == f'/datasets/{key.lower()}'}
    print(f'Landing page IDs: old={len(older)}, new={len(newer)}, shared={len(common)}, '
          f'changed={len(changed)}')
    print(f'Changed landing pages now using /datasets/<record-id>: {len(canonical_datasets)}')
    print(f'Shared sublayer IDs: {len(layered)}; previously /datasets/: {len(candidates)}')
    print(f'Same sublayer ID, /datasets/ to bare /maps/: {len(moved)}; '
          f'also lost service layer number: {len(lost_service_layer)}')
    print(f'Missing old sublayer IDs now represented by a new bare item /maps/ entry: '
          f'{len(bare)} IDs across {len({key.split("_")[0] for key in bare})} items')


if __name__ == '__main__':
    feed = FEED.read_bytes()
    print(f'Feed: {len(json.loads(feed)["dataset"])} datasets; SHA-256 {hashlib.sha256(feed).hexdigest()}')
    old, new = extract(OLD, feed), extract(NEW, feed)
    print(f'Extraction: {sum(old.values())} pre-merge rows, {sum(new.values())} post-merge rows; '
          f'{sum((old - new).values())} pre-only, {sum((new - old).values())} post-only')
    for row in new:
        if row[0] == CONTOURS:
            print('Contours:', row[1], row[3])
    compare_landing_pages()
    assert old == new, 'Extraction differs between revisions'
