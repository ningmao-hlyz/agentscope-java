# Copyright 2024-2026 the original author or authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Take over a Run while A still owns its lease and its model reply is pending."""

import json
import queue
import threading
import time
import uuid

import psycopg


def _live_lease(fx, run_id):
    query = psycopg.sql.SQL("""
        SELECT payload::jsonb #> '{{execution,head}}',
               floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
        FROM {}.durable_records WHERE payload::jsonb #>> '{{execution,head,id}}' = %s
    """).format(psycopg.sql.Identifier(fx.schema))
    with psycopg.connect(fx.dsn, connect_timeout=5) as db:
        db.execute("SET LOCAL statement_timeout = '5s'")
        rows = db.execute(query, (run_id,)).fetchall()
    assert len(rows) == 1, (run_id, len(rows))
    head, now = rows[0]
    assert head['status'] == 'RUNNING' and head['owner'] and head['lastRunId'], head
    assert head['expiresAt'] > now, (head, now)
    return {key: head[key] for key in ('owner', 'epoch', 'expiresAt', 'lastRunId')}


def _succeeded(session, run_id, expected_reply):
    deadline = time.monotonic() + 55
    while True:
        result = session.command('run', {'runId': run_id})
        assert result['runId'] == run_id, result
        if result['status'] in ('SUCCEEDED', 'FAILED', 'CANCELLED'):
            assert result['status'] == 'SUCCEEDED' and expected_reply in json.dumps(result['output']), result
            return result['status']
        if time.monotonic() >= deadline:
            raise AssertionError(f'No terminal result for {run_id}: {result}')
        time.sleep(.2)


def run(fx):
    session = fx.session()
    nonce = uuid.uuid4().hex
    committed = 'committed-A-' + nonce
    prompt = 'hold live lease'
    recovered = 'recovered live lease'

    def seed_reply(body, replica):
        return {'role': 'assistant', 'content': f'committed-{replica}-{nonce}'}

    fx.model_reply = seed_reply
    seed = session.command('submit', {'input': 'commit before failover', 'maxModelCalls': 10})['runId']
    _succeeded(session, seed, committed)

    # Inspect both suspended requests on the scenario thread so failures reach the caller.
    arrivals = queue.Queue()
    release_model = threading.Event()

    def hold_reply(body, replica):
        arrivals.put((replica, time.monotonic(), body))
        release_model.wait()
        if replica == 'B':
            return {'role': 'assistant', 'content': recovered}
        return None

    def expect_request(replica, timeout):
        try:
            actual, arrived, body = arrivals.get(timeout=timeout)
        except queue.Empty:
            raise AssertionError(f'No primary model request from {replica} for {run_id}') from None
        assert actual == replica, (run_id, replica, actual)
        messages = body['messages']
        latest = max((i for i, m in enumerate(messages) if m['role'] == 'user'), default=-1)
        assert latest >= 0 and prompt in str(messages[latest]['content']), (replica, messages)
        assert any(m['role'] == 'assistant' and committed in str(m['content'])
                   for m in messages[:latest]), (replica, 'missing committed history', messages)
        return arrived

    fx.model_reply = hold_reply
    try:
        run_id = session.command('submit', {'input': prompt, 'maxModelCalls': 10})['runId']
        assert run_id != seed, run_id
        expect_request('A', 55)
        b = fx.start_standby()
        ready = fx.route_states('UP', 'UP')['public']
        assert ready['replica-a']['connections'] > 0 and ready['replica-b']['connections'] == 0, ready
        before = _live_lease(fx, run_id)
        assert fx.a.poll() is None and b.poll() is None and arrivals.empty(), run_id
        crash_started = time.monotonic()
        fx.crash_a()
        takeover_seconds = expect_request('B', 85) - crash_started
        assert takeover_seconds >= 0 and fx.a.poll() is not None, run_id
        after = _live_lease(fx, run_id)
        assert after['epoch'] > before['epoch'] and after['owner'] != before['owner'], (before, after)
        assert after['lastRunId'] != before['lastRunId'], (before, after)
    finally:
        release_model.set()

    status = _succeeded(session, run_id, recovered)
    terminals = [e['type'] for e in session.events() if e.get('runId') == run_id
                 and e['type'] in ('run.succeeded', 'run.failed', 'run.cancelled')]
    assert terminals == ['run.succeeded'], (run_id, terminals)
    routed = fx.route_states('DOWN', 'UP')
    assert routed['public']['replica-b']['connections'] > 0 and b.poll() is None, routed
    assert arrivals.empty(), 'unexpected additional primary model request'
    return {'status': 'passed', 'scenario': 'active-lease', 'sessionId': session.id, 'seedRunId': seed,
            'runId': run_id, 'aLease': before, 'bLease': after, 'terminal': status,
            'terminalEvents': terminals, 'takeoverSeconds': round(takeover_seconds, 3),
            'replayedCommittedHistory': True, 'gatewayPort': fx.gateway, 'routes': routed}
