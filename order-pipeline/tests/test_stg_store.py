import os
import unittest
from pathlib import Path

try:
    import psycopg2
except ImportError:
    psycopg2 = None

from stg_store import save_order
from test_stg_enrichment import Catalog, raw_order


@unittest.skipUnless(psycopg2 and os.getenv('CDM_TEST_DSN'), 'Нет тестовой базы PostgreSQL')
class StgStoreTests(unittest.TestCase):
    def setUp(self):
        self.conn = psycopg2.connect(os.environ['CDM_TEST_DSN'])
        with self.conn, self.conn.cursor() as cur:
            cur.execute((Path(__file__).parent.parent / 'stg_schema.sql').read_text())
            cur.execute('TRUNCATE stg.order_events, stg.outbox, stg.order_latest RESTART IDENTITY CASCADE')

    def tearDown(self):
        self.conn.close()

    def test_repeat_and_distinct_update(self):
        msg = raw_order()
        self.assertTrue(save_order(self.conn, msg, Catalog()))
        self.assertFalse(save_order(self.conn, msg, Catalog()))
        msg['payload']['final_status'] = 'CANCELLED'
        self.assertTrue(save_order(self.conn, msg, Catalog()))
        with self.conn.cursor() as cur:
            cur.execute('SELECT count(*) FROM stg.order_events')
            self.assertEqual(cur.fetchone()[0], 2)
            cur.execute('SELECT payload->\'payload\'->>\'status\' FROM stg.outbox ORDER BY id')
            self.assertEqual([r[0] for r in cur.fetchall()], ['CLOSED', 'CANCELLED'])
        msg['payload']['final_status'] = 'CLOSED'
        self.assertTrue(save_order(self.conn, msg, Catalog()))

    def test_invalid_dictionary_does_not_write(self):
        msg = raw_order()
        msg['payload']['user']['id'] = 'unknown'
        with self.assertRaises(ValueError):
            save_order(self.conn, msg, Catalog())
        with self.conn.cursor() as cur:
            cur.execute('SELECT count(*) FROM stg.order_events')
            self.assertEqual(cur.fetchone()[0], 0)
