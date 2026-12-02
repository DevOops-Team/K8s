#!/usr/bin/env python3
"""Read-only, paginated job recovery diagnostics. Never writes AWS/Kubernetes resources."""
import argparse
import json
from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from recovery.hold_reason import hold_reason_code
from runtime.tracing import traceparent


def summarize(record):
    event = record.get('event', {})
    parent = traceparent(event.get('traceparent'))
    result = {key: record.get(key) for key in ('state', 'action', 'reason', 'failure_class',
             'stage', 'stopped_stage', 'waiting_phase', 'retry_count', 'created_at', 'updated_at')}
    # No raw event, detail, credential, original JobSet or progress payload is printed.
    result.update(event_id=event.get('event_id'), job_id=event.get('job_id'),
                  generation=record.get('generation', event.get('generation')),
                  reason_code=hold_reason_code(record.get('reason')),
                  trace_id=parent.split('-')[1] if parent else None)
    keys = ('schema_version', 'recorded_at', 'stage', 'reason_code', 'blocking_evidence',
            'last_check', 'source_generation', 'target_generation', 'relocation_request')
    diagnostic = record.get('hold_diagnostic')
    if isinstance(diagnostic, dict):
        result['hold_diagnostic'] = {key: diagnostic[key] for key in keys if key in diagnostic}
    history = record.get('hold_history')
    if isinstance(history, list):
        result['hold_history'] = [{key: entry[key] for key in keys if key in entry}
                                  for entry in history if isinstance(entry, dict)]
    return result


def records(table, job_id):
    args = dict(ConsistentRead=True, FilterExpression='#kind = :kind AND #event.#job = :job',
                ExpressionAttributeNames={'#kind': 'kind', '#event': 'event', '#job': 'job_id'},
                ExpressionAttributeValues={':kind': 'event', ':job': job_id})
    while True:
        response = table.scan(**args)
        yield from response.get('Items', [])
        if not response.get('LastEvaluatedKey'):
            return
        args['ExclusiveStartKey'] = response['LastEvaluatedKey']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--job-id', required=True)
    parser.add_argument('--region', default='us-east-2')
    parser.add_argument('--table', default='devoops-prod-recovery')
    parser.add_argument('--records-file', type=Path, help='offline JSON array; does not contact AWS')
    args = parser.parse_args()
    if args.records_file:
        source = json.loads(args.records_file.read_text())
    else:
        import boto3
        source = records(boto3.resource('dynamodb', region_name=args.region).Table(args.table), args.job_id)
    for record in source:
        if record.get('event', {}).get('job_id') == args.job_id:
            print(json.dumps(summarize(record), default=str, ensure_ascii=False))


if __name__ == '__main__':
    main()
