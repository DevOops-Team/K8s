#!/usr/bin/env python3
"""Request a one-shot HOLD recheck with the operator's AWS identity; never edit fencing."""
import argparse
import time
import uuid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--table', required=True)
    parser.add_argument('--region', required=True)
    parser.add_argument('--event-id', required=True)
    parser.add_argument('--note', required=True, help='What was corrected and how it was verified (no secrets)')
    args = parser.parse_args()
    if not args.note.strip():
        parser.error('a correction/verification note is required')
    import boto3
    session = boto3.Session(region_name=args.region)
    actor = session.client('sts').get_caller_identity()['Arn']
    table = session.resource('dynamodb').Table(args.table)
    key = {'pk': 'event#' + args.event_id}
    record = table.get_item(Key=key, ConsistentRead=True).get('Item', {})
    if record.get('state') != 'HOLD':
        raise SystemExit('Only a current HOLD can be rechecked')
    generation = record.get('event', {}).get('generation')
    if generation is None:
        raise SystemExit('Unknown execution identity must be repaired at its trusted source')
    pending = record.get('hold_recheck_request', {})
    now = int(time.time())
    if pending.get('id') != record.get('hold_recheck_consumed') and pending.get('expires_at', 0) > now:
        raise SystemExit('An unconsumed request already exists')
    request = dict(id=str(uuid.uuid4()), actor=actor, note=args.note.strip(),
                   reason=record['reason'], generation=generation, requested_at=now, expires_at=now+900)
    table.update_item(Key=key,
        UpdateExpression='SET hold_recheck_request=:request, hold_poll_next_at=:zero',
        ConditionExpression='#s=:held AND #r=:reason AND #e.#g=:generation AND '
                            '(attribute_not_exists(hold_recheck_request) OR hold_recheck_request=:previous)',
        ExpressionAttributeNames={'#s':'state','#r':'reason','#e':'event','#g':'generation'},
        ExpressionAttributeValues={':request':request, ':zero':0, ':held':'HOLD',
                                   ':reason':record['reason'], ':generation':generation, ':previous':pending})
    print('HOLD recheck requested:', args.event_id, request['id'])


if __name__ == '__main__':
    main()
