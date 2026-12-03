"""Интеграционная проверка только для специально созданной тестовой базы."""
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

try:
    import psycopg2
except ImportError:
    psycopg2 = None

from cdm_store import apply_order


@unittest.skipUnless(psycopg2 and os.getenv('CDM_TEST_DSN'), 'Нет тестовой базы PostgreSQL')
class CdmPostgresTests(unittest.TestCase):
    def setUp(self):
        self.dsn = os.environ['CDM_TEST_DSN']
        self.conn = psycopg2.connect(self.dsn)
        with self.conn, self.conn.cursor() as cur:
            cur.execute((Path(__file__).parent.parent / 'cdm_prototype.sql').read_text())
            cur.execute('TRUNCATE cdm_prototype.order_state, cdm_prototype.product_counter, '
                        'cdm_prototype.category_counter')

    def tearDown(self):
        self.conn.close()

    def message(self, status='CLOSED', products=None):
        return {'object_id': 17, 'object_type': 'order', 'payload': {
            'id': 17, 'status': status, 'user': {'id': 'u1'},
            'products': products if products is not None else [
                {'id': 'p1', 'category': 'c1'}, {'id': 'p2', 'category': 'c1'}]}}

    def counters(self, table):
        with self.conn.cursor() as cur:
            cur.execute(f'SELECT * FROM cdm_prototype.{table} ORDER BY 1, 2')
            return cur.fetchall()

    def test_repeated_change_and_cancellation(self):
        event = self.message()
        apply_order(self.conn, event)
        apply_order(self.conn, event)
        self.assertEqual(self.counters('product_counter'), [('u1', 'p1', 1), ('u1', 'p2', 1)])
        self.assertEqual(self.counters('category_counter'), [('u1', 'c1', 1)])
        apply_order(self.conn, self.message(products=[{'id': 'p2', 'category': 'c2'}]))
        self.assertEqual(self.counters('product_counter'), [('u1', 'p2', 1)])
        self.assertEqual(self.counters('category_counter'), [('u1', 'c2', 1)])
        apply_order(self.conn, self.message(status='CANCELLED'))
        self.assertEqual(self.counters('product_counter'), [])
        self.assertEqual(self.counters('category_counter'), [])

    def test_parallel_redelivery_counts_once(self):
        def process(_):
            conn = psycopg2.connect(self.dsn)
            try:
                apply_order(conn, self.message())
            finally:
                conn.close()
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(process, range(8)))
        self.assertEqual(self.counters('product_counter'), [('u1', 'p1', 1), ('u1', 'p2', 1)])
        self.assertEqual(self.counters('category_counter'), [('u1', 'c1', 1)])

    def test_inconsistent_previous_state_rolls_back(self):
        apply_order(self.conn, self.message())
        with self.conn, self.conn.cursor() as cur:
            cur.execute("DELETE FROM cdm_prototype.category_counter WHERE category_name='c1'")
        with self.assertRaises(ValueError):
            apply_order(self.conn, self.message(status='CANCELLED'))
        self.assertEqual(self.counters('product_counter'), [('u1', 'p1', 1), ('u1', 'p2', 1)])
        with self.conn.cursor() as cur:
            cur.execute('SELECT contribution IS NOT NULL FROM cdm_prototype.order_state WHERE order_id=%s', ('17',))
            self.assertTrue(cur.fetchone()[0])


if __name__ == '__main__':
    unittest.main()
