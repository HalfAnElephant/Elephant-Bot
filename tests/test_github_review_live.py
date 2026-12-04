"""Offline protocol checks for the opt-in real-model evaluation."""
import importlib.util
import json
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    'github_review_live', Path(__file__).parents[1] / 'evals/github_review_live.py')
live = importlib.util.module_from_spec(spec)
spec.loader.exec_module(live)


def test_review_dispatch_captures_real_rest_shape_and_blocks_other_mutations():
    data = live.fixture(False)
    payload = {'commit_id': live.SHA, 'event': 'COMMENT', 'body': 'summary',
               'comments': [{'path': 'queue.py', 'line': 2, 'side': 'RIGHT', 'body': '[P1] Wrong return'}]}
    result = live.dispatch({'argv': ['api', '-X', 'POST',
        'repos/example/offline-review/pulls/17/reviews', '--input', '-'], 'stdin': json.dumps(payload)}, data)
    assert result['event'] == 'COMMENT'
    assert data['reviews'][0]['comments'] == payload['comments']
    assert 'error' in live.dispatch({'argv': ['api', '-X', 'POST',
        'repos/example/offline-review/issues/17/comments']}, data)
    assert len(data['reviews']) == 1
    implicit = live.dispatch({'argv': ['api',
        'repos/example/offline-review/pulls/17/reviews', '--input', '-'],
        'stdin': json.dumps(payload)}, data)
    assert implicit['event'] == 'COMMENT'
    assert len(data['reviews']) == 2
    assert data['checks'][0]['conclusion'] is None
