import os
import unittest
from pathlib import Path

try:
    import psycopg2
except ImportError:
    psycopg2 = None

from cdm_service_store import apply_event
from dds_store import save_order


@unittest.skipUnless(psycopg2 and os.getenv('CDM_TEST_DSN'), 'Нет тестовой базы PostgreSQL')
class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.conn = psycopg2.connect(os.environ['CDM_TEST_DSN'])
        with self.conn, self.conn.cursor() as cur:
            cur.execute((Path(__file__).parent.parent / 'schema.sql').read_text())
            cur.execute('TRUNCATE dds.h_user, dds.h_restaurant, dds.h_product, dds.h_category, dds.h_order, '
                        'dds.order_revision, dds.outbox, cdm.order_state, cdm.user_product_counters, '
                        'cdm.user_category_counters RESTART IDENTITY CASCADE')

    def tearDown(self):
        self.conn.close()

    def message(self, status='CLOSED', product='p1'):
        return {'object_id': 17, 'object_type': 'order', 'payload': {
            'id': 17, 'status': status, 'date': '2022-11-19 16:06:36',
            'cost': 300, 'payment': 300, 'user': {'id': 'u1', 'name': 'Имя'},
            'restaurant': {'id': 'r1', 'name': 'Ресторан'},
            'products': [{'id': product, 'name': 'Блюдо', 'category': 'Категория'}]}}

    def events(self):
        with self.conn.cursor() as cur:
            cur.execute('SELECT payload FROM dds.outbox ORDER BY id')
            return [row[0] for row in cur.fetchall()]

    def counter(self, table):
        with self.conn.cursor() as cur:
            item = 'product_id' if table == 'user_product_counters' else 'category_id'
            cur.execute(f'SELECT user_id,{item},order_cnt FROM cdm.{table} ORDER BY 1,2')
            return cur.fetchall()

    def test_revisions_replays_and_out_of_order_cdm(self):
        first = self.message()
        self.assertEqual(save_order(self.conn, first), (1, True))
        self.assertEqual(save_order(self.conn, first), (1, False))
        self.assertEqual(save_order(self.conn, self.message(product='p2')), (2, True))
        self.assertEqual(save_order(self.conn, first), (3, True))
        self.assertEqual(save_order(self.conn, self.message(status='CANCELLED')), (4, True))
        events = self.events()
        self.assertEqual([e['version'] for e in events], [1, 2, 3, 4])
        self.assertTrue(apply_event(self.conn, events[0]))
        self.assertFalse(apply_event(self.conn, events[0]))
        self.assertTrue(apply_event(self.conn, events[2]))
        self.assertFalse(apply_event(self.conn, events[1]))
        self.assertEqual(self.counter('user_product_counters'), [('u1', 'p1', 1)])
        self.assertEqual(self.counter('user_category_counters'), [('u1', 'Категория', 1)])
        self.assertTrue(apply_event(self.conn, events[3]))
        self.assertEqual(self.counter('user_product_counters'), [])
        self.assertEqual(self.counter('user_category_counters'), [])
        with self.conn.cursor() as cur:
            cur.execute('SELECT count(*) FROM dds.h_product')
            self.assertEqual(cur.fetchone()[0], 2)
            cur.execute('SELECT count(*) FROM dds.l_order_product')
            self.assertEqual(cur.fetchone()[0], 2)

    def test_invalid_message_does_not_write_outbox(self):
        msg = self.message()
        msg['payload']['products'][0].pop('category')
        with self.assertRaises(ValueError):
            save_order(self.conn, msg)
        self.assertEqual(self.events(), [])


if __name__ == '__main__':
    unittest.main()
