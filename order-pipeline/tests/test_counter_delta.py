import unittest

from counter_delta import counter_delta
from order_contract import CounterKeys


def state(order='1', user='u', products=('p1', 'p2'), categories=('c1',)):
    return CounterKeys(order, user, products, categories)


class CounterDeltaTests(unittest.TestCase):
    def test_close_order_and_ignore_duplicate_products(self):
        products, categories = counter_delta(None, state(products=('p1', 'p1', 'p2')))
        self.assertEqual(products, {('u', 'p1'): 1, ('u', 'p2'): 1})
        self.assertEqual(categories, {('u', 'c1'): 1})

    def test_redelivery_does_not_increment(self):
        self.assertEqual(counter_delta(state(), state()), ({}, {}))

    def test_cancel_order_reverts_previous_contribution(self):
        products, categories = counter_delta(state(), None)
        self.assertEqual(products, {('u', 'p1'): -1, ('u', 'p2'): -1})
        self.assertEqual(categories, {('u', 'c1'): -1})

    def test_changed_products_keep_common_category(self):
        products, categories = counter_delta(state(), state(products=('p2', 'p3')))
        self.assertEqual(products, {('u', 'p1'): -1, ('u', 'p3'): 1})
        self.assertEqual(categories, {})

    def test_different_orders_are_rejected(self):
        with self.assertRaises(ValueError):
            counter_delta(state(), state(order='2'))


if __name__ == '__main__':
    unittest.main()
