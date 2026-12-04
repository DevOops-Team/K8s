#!/usr/bin/env python3
"""Queue an explicit, generation-bound RR cancellation using operator AWS credentials."""
import argparse
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import time
import uuid


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--recovery-table',required=True)
    parser.add_argument('--fencing-table',required=True)
    parser.add_argument('--region',required=True)
    parser.add_argument('--recovery-id',required=True)
    parser.add_argument('--reason',choices=('operator_cancel','user_stop'),default='operator_cancel')
    parser.add_argument('--note',required=True,help='Approval/user request reference and verification (no secrets)')
    args=parser.parse_args()
    if not args.note.strip():parser.error('verification note is required')
    import boto3
    from integrations.dynamodb import Store
    session=boto3.Session(region_name=args.region)
    actor=session.client('sts').get_caller_identity()['Arn']
    db=session.resource('dynamodb')
    store=Store(db.Table(args.recovery_table),db.Table(args.fencing_table))
    record=store.get(args.recovery_id);event=record['event']
    fence=store.fencing_record(event['job_id'])
    if (not record.get('relocation_request') or fence.get('recovery_id') != args.recovery_id
            or fence.get('generation') != event['generation']+1
            or fence.get('recovery_from_gen') != event['generation']
            or fence.get('recovery_to_gen') != event['generation']+1):
        raise SystemExit('Current owned recovery and existing RR required')
    request=dict(id='operator-'+str(uuid.uuid4()),reason=args.reason,actor=actor,note=args.note.strip(),
        job_id=event['job_id'],recovery_id=args.recovery_id,from_generation=event['generation'],
        to_generation=event['generation']+1,rr_name=record['relocation_request'],requested_at=int(time.time()))
    saved=store.queue_explicit_cancel(record,request)
    print('Cancellation intent queued (not termination proof):',saved['explicit_cancel_request']['id'])


if __name__=='__main__':main()
