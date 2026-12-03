"""Транзакционное хранение исходного и обогащённого события STG."""
import hashlib
import json

from stg_enrichment import enrich_order


def save_order(connection, message, catalog):
    """Сохранить исходное событие и запись outbox одной транзакцией.

    Дедупликация выполняется по содержимому исходного события. Она не
    устанавливает хронологический порядок разных изменений одного заказа.
    """
    enriched = enrich_order(message, catalog)
    raw = json.dumps(message, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    output = json.dumps(enriched, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    event_hash = hashlib.sha256(raw.encode('utf-8')).hexdigest()
    with connection:
        with connection.cursor() as cur:
            cur.execute('INSERT INTO stg.order_events(object_id,object_type,sent_dttm,payload,event_hash) '
                        'VALUES (%s,%s,%s,%s::jsonb,%s) ON CONFLICT(event_hash) DO NOTHING RETURNING id',
                        (str(message['object_id']), message['object_type'], message.get('sent_dttm'),
                         json.dumps(message['payload'], ensure_ascii=False), event_hash))
            inserted = cur.fetchone()
            if inserted is None:
                return False
            cur.execute('INSERT INTO stg.outbox(event_id,object_id,payload) VALUES (%s,%s,%s::jsonb)',
                        (inserted[0], str(message['object_id']), output))
            return True
