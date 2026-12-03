"""Транзакционное хранение исходного и обогащённого события STG."""
import hashlib
import json

from stg_enrichment import enrich_order


def save_order(connection, message, catalog):
    """Сохранить исходное событие и запись outbox одной транзакцией.

    Пропускается только повтор последнего состояния заказа. Более старый
    повтор нельзя отличить от возврата к предыдущему состоянию без версии.
    """
    enriched = enrich_order(message, catalog)
    raw = json.dumps(message, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    output = json.dumps(enriched, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    event_hash = hashlib.sha256(raw.encode('utf-8')).hexdigest()
    with connection:
        with connection.cursor() as cur:
            cur.execute('SELECT pg_advisory_xact_lock(hashtext(%s))',
                        ('stg:' + str(message['object_type']) + ':' + str(message['object_id']),))
            cur.execute('SELECT event_hash FROM stg.order_latest WHERE object_type=%s AND object_id=%s',
                        (message['object_type'], str(message['object_id'])))
            previous = cur.fetchone()
            if previous and previous[0] == event_hash:
                return False
            cur.execute('INSERT INTO stg.order_events(object_id,object_type,sent_dttm,payload,event_hash) '
                        'VALUES (%s,%s,%s,%s::jsonb,%s) RETURNING id',
                        (str(message['object_id']), message['object_type'], message.get('sent_dttm'),
                         json.dumps(message['payload'], ensure_ascii=False), event_hash))
            inserted = cur.fetchone()
            cur.execute('INSERT INTO stg.order_latest(object_type,object_id,event_hash) VALUES (%s,%s,%s) '
                        'ON CONFLICT(object_type,object_id) DO UPDATE SET event_hash=EXCLUDED.event_hash',
                        (message['object_type'], str(message['object_id']), event_hash))
            cur.execute('INSERT INTO stg.outbox(event_id,object_id,payload) VALUES (%s,%s,%s::jsonb)',
                        (inserted[0], str(message['object_id']), output))
            return True
