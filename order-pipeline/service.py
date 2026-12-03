"""Сервисы DDS и CDM. Переменные окружения описаны в README."""
import json
import logging
import os
import signal
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import psycopg2
from confluent_kafka import Consumer, KafkaException, Producer

from cdm_service_store import apply_event
from dds_store import save_order
from stg_store import save_order as save_stg_order
from stg_catalog import RedisCatalog

LOG = logging.getLogger('order-pipeline')
STOP = threading.Event()
READY = threading.Event()


class Health(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200 if self.path == '/health' and READY.is_set() and not STOP.is_set() else 503)
        self.end_headers()
        self.wfile.write(b'ok' if READY.is_set() and not STOP.is_set() else b'not ready')

    def log_message(self, format, *args):
        pass


def kafka_options():
    options = {'bootstrap.servers': os.environ['KAFKA_BOOTSTRAP_SERVERS'],
               'security.protocol': os.getenv('KAFKA_SECURITY_PROTOCOL', 'PLAINTEXT')}
    if options['security.protocol'] in ('SASL_SSL', 'SASL_PLAINTEXT'):
        options.update({'sasl.mechanism': os.getenv('KAFKA_SASL_MECHANISM', 'SCRAM-SHA-512'),
                        'sasl.username': os.environ['KAFKA_USERNAME'],
                        'sasl.password': os.environ['KAFKA_PASSWORD']})
    if os.getenv('KAFKA_CA_FILE'):
        options['ssl.ca.location'] = os.environ['KAFKA_CA_FILE']
    return options


def publish_pending(connection, producer, topic, role):
    """Публикует по очереди; повтор после сбоя безопасен для CDM."""
    while not STOP.is_set():
        with connection:
            with connection.cursor() as cur:
                # Один издатель для всей очереди сохраняет порядок версий заказа.
                cur.execute('SELECT pg_try_advisory_xact_lock(hashtext(%s))', (role + ':outbox',))
                if not cur.fetchone()[0]:
                    return
                table, key = ('stg.outbox', 'object_id') if role == 'stg' else ('dds.outbox', 'order_id')
                cur.execute(f'SELECT id,{key},payload FROM {table} WHERE published_at IS NULL '
                            'ORDER BY id LIMIT 1 FOR UPDATE')
                row = cur.fetchone()
                if row is None:
                    return
                outbox_id, order_id, payload = row
                delivery_errors = []

                def delivered(error, message):
                    if error is not None:
                        delivery_errors.append(str(error))

                producer.produce(topic, key=order_id.encode(),
                                 value=json.dumps(payload, ensure_ascii=False).encode(), on_delivery=delivered)
                if producer.flush(30) or delivery_errors:
                    raise RuntimeError('Не удалось подтвердить публикацию в Kafka')
                cur.execute(f'UPDATE {table} SET published_at=now() WHERE id=%s', (outbox_id,))


def main():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    role = os.environ['SERVICE_ROLE']
    if role not in ('stg', 'dds', 'cdm'):
        raise ValueError('SERVICE_ROLE должен быть stg, dds или cdm')
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: STOP.set())
    server = HTTPServer(('0.0.0.0', int(os.getenv('HEALTH_PORT', '8080'))), Health)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    connection = psycopg2.connect(os.environ['POSTGRES_DSN'])
    params = kafka_options()
    consumer = Consumer(dict(params, **{'group.id': os.environ['KAFKA_GROUP_ID'],
                                        'auto.offset.reset': 'earliest', 'enable.auto.commit': False}))
    consumer.subscribe([os.environ['KAFKA_SOURCE_TOPIC']])
    producer = Producer(dict(params, **{'acks': 'all', 'enable.idempotence': True})) if role in ('stg', 'dds') else None
    catalog = RedisCatalog.from_env() if role == 'stg' else None
    READY.set()
    try:
        while not STOP.is_set():
            if producer:
                publish_pending(connection, producer, os.environ['KAFKA_DESTINATION_TOPIC'], role)
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            event = json.loads(msg.value().decode('utf-8'))
            if role == 'stg':
                save_stg_order(connection, event, catalog)
                publish_pending(connection, producer, os.environ['KAFKA_DESTINATION_TOPIC'], role)
            elif role == 'dds':
                save_order(connection, event)
                publish_pending(connection, producer, os.environ['KAFKA_DESTINATION_TOPIC'], role)
            else:
                apply_event(connection, event)
            # Ошибка до commit приводит к повторному чтению после перезапуска.
            consumer.commit(message=msg, asynchronous=False)
            LOG.info('Обработано сообщение: topic=%s partition=%s offset=%s', msg.topic(), msg.partition(), msg.offset())
    finally:
        STOP.set()
        READY.clear()
        consumer.close()
        connection.close()
        server.shutdown()


if __name__ == '__main__':
    main()
