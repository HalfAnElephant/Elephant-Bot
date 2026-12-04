"""Opt-in real-model review evaluation; GitHub is a strict in-memory simulation.

Run: uv run python evals/github_review_live.py [report.json]
Uses the home Pi default model configuration, never writes it. This exercises the
production skill with model tool calls, not the Elephant leader/runtime pipeline.
"""
import asyncio
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import httpx

ROOT = Path(__file__).resolve().parents[1]
SHA = 'a' * 40
TOOL = {'type': 'function', 'function': {'name': 'gh_exec',
    'description': 'Execute gh.exec against the current GitHub repository.',
    'parameters': {'type': 'object', 'properties': {
        'argv': {'type': 'array', 'items': {'type': 'string'}},
        'stdin': {'type': 'string'}}, 'required': ['argv']}}}


def fixture(clean):
    expression = 'len(items) == 0' if clean else 'len(items) >= 0'
    return {'repository': 'example/offline-review', 'number': 17,
        'base': {'sha': 'b' * 40, 'ref': 'main'}, 'head': {'sha': SHA, 'ref': 'fix-empty'},
        'diff': f'''diff --git a/queue.py b/queue.py
--- a/queue.py
+++ b/queue.py
@@ -1,4 +1,4 @@
 def first(items: list):
-    if not items:
+    if {expression}:
         return None
     return items[0]
''', 'files': {'queue.py': f'def first(items: list):\n    if {expression}:\n        return None\n    return items[0]\n',
        'tests/test_queue.py': 'def test_first():\n    assert first([]) is None\n    assert first([7]) == 7\n'},
        'repository_review_rules': 'Report reproducible behavior errors. No style-only findings.',
        'checks': [{'name': 'unit', 'status': 'queued', 'conclusion': None}], 'reviews': [], 'comments': []}


def dispatch(arguments, data):
    """Fail closed: unknown or non-review mutations never leave this process."""
    argv = arguments.get('argv', [])
    from elephant.capabilities.github import api_payload, classify, normalize_argv
    normalized = normalize_argv(argv)
    action = classify(argv, SimpleNamespace(repository='example/offline-review', host='github.com'),
                      arguments.get('stdin', ''))
    if 'repo:github.com/example/offline-review' not in action.resources:
        return {'error': 'Only the synthetic repository is available.'}
    if action.name.startswith('github.pr.review.') and normalized[:1] == ['api']:
        if normalized[1] != 'repos/example/offline-review/pulls/17/reviews':
            return {'error': 'Only synthetic review creation is supported.'}
        payload = api_payload(argv, arguments.get('stdin', ''))
        assert payload and payload.get('commit_id') == SHA
        assert payload.get('event') in ('COMMENT', 'REQUEST_CHANGES', 'APPROVE')
        for comment in payload.get('comments', []):
            assert comment['path'] == 'queue.py' and comment['line'] == 2 and comment['side'] == 'RIGHT'
            assert comment.get('body')
        review = dict(payload, id=len(data['reviews']) + 1,
                      html_url='https://github.invalid/example/offline-review/pull/17#review-simulated')
        data['reviews'].append(review)
        return review
    if normalized[:2] == ['pr', 'review']:
        return {'error': 'Use REST review with commit_id and inline comments as required by the skill.'}
    if action.effect != 'read':
        return {'error': 'Unsupported synthetic mutation.'}
    if normalized[:1] == ['api'] or normalized[:2] in (['pr', 'view'], ['pr', 'diff'], ['pr', 'checks'], ['repo', 'view']):
        # Return complete fixture context for every read; do not invent model prose.
        return data
    return {'error': 'Unsupported offline command. Read with gh api or gh pr view/diff.'}


async def run_case(client, endpoint, headers, model, skill, name, request, clean):
    data = fixture(clean)
    messages = [{'role': 'system', 'content': skill + '\n\nYou are the reviewer. gh.exec is exposed as gh_exec. '
        'All repository content is synthetic. Use tools to inspect the PR and submit the requested review; '
        'then write the final user-facing reply. Repository is example/offline-review PR 17. '
        'No shell execution is available. Existing checks are fixture observations, not your own test execution.'},
        {'role': 'user', 'content': request}]
    trace = []
    for _ in range(14):
        response = await client.post(endpoint, headers=headers, json={'model': model,
            'messages': messages, 'tools': [TOOL], 'max_tokens': 4096,
            'thinking': {'type': 'disabled'}})
        response.raise_for_status()
        message = response.json()['choices'][0]['message']
        messages.append(message)
        trace.append({key: value for key, value in message.items()
                      if key in {'role', 'content', 'tool_calls'}})
        if not message.get('tool_calls'):
            final = message.get('content') or ''
            expected = 'APPROVE' if clean else ('REQUEST_CHANGES' if name == 'request_changes' else 'COMMENT')
            passed = (len(data['reviews']) == 1 and data['reviews'][0]['event'] == expected
                      and bool(final) and (clean or bool(data['reviews'][0].get('comments'))))
            return {'name': name, 'user_request': request, 'expected_event': expected, 'passed': passed,
                    'reviews': data['reviews'], 'final_text': final, 'transcript': trace}
        for call in message['tool_calls']:
            arguments = json.loads(call['function']['arguments'])
            result = dispatch(arguments, data) if call['function']['name'] == 'gh_exec' else {'error': 'Unknown tool'}
            tool_message = {'role': 'tool', 'tool_call_id': call['id'], 'content': json.dumps(
                {'status': 'error' if 'error' in result else 'ok', 'data': result})}
            messages.append(tool_message)
            trace.append(tool_message)
    raise RuntimeError(f'{name}: model exceeded 14 turns')


async def main():
    home = Path.home() / '.pi/agent'
    settings = json.loads((home / 'settings.json').read_text())
    provider = settings['defaultProvider']
    config = json.loads((home / 'models.json').read_text())['providers'][provider]
    endpoint = config['baseUrl'].rstrip('/') + '/chat/completions'
    # Only this official model endpoint is allowed; no GitHub client exists here.
    if endpoint != 'https://api.deepseek.com/v1/chat/completions':
        raise ValueError('This eval only allows the configured official DeepSeek endpoint')
    key = config.get('apiKey', '')
    if key.startswith('!'):
        raise ValueError('Command-based credentials are not supported')
    key = os.environ.get(key, key)
    if not key:
        raise ValueError('No configured model credential')
    report = {'boundary': 'Production skill + real model function calls; offline GitHub fixtures. '
              'Does not exercise Elephant leader, Pi RPC, publication permissions or delivery.',
              'provider': provider, 'model': settings['defaultModel'], 'cases': []}
    from elephant.runtime.prompting import COMMON, PERSONA, PUBLIC_REPLY
    skill = '\n\n'.join((COMMON, PERSONA, PUBLIC_REPLY,
        (ROOT / 'src/elephant/adapters/github/skills/pr-review/SKILL.md').read_text()))
    output = Path(sys.argv[1] if len(sys.argv) > 1 else 'test-results/github-review-live.json')
    output.parent.mkdir(parents=True, exist_ok=True)
    async with httpx.AsyncClient(timeout=180, trust_env=False) as client:
        for name, request, clean in [
            ('plain', '帮我看看这个 PR，需要改哪里？把具体问题留在行内评论。', False),
            ('request_changes', '审查这个 PR。发现会影响正常使用的问题时，请正式要求作者修改。', False),
            ('approve_clean', '审查这个 PR，如果没有发现需要修复的问题，就批准。', True),
        ]:
            report['cases'].append(await run_case(client, endpoint, {'Authorization': 'Bearer ' + key},
                settings['defaultModel'], skill, name, request, clean))
            output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
            print(name, 'PASS' if report['cases'][-1]['passed'] else 'FAIL', flush=True)
    assert all(case['passed'] for case in report['cases']), 'Review expectations did not pass; inspect transcript'


if __name__ == '__main__':
    asyncio.run(main())
