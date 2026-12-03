import unittest
from order_contract import counter_keys


def message(status='CLOSED'):
    return {'object_id': 42, 'object_type': 'order', 'payload': {
        'id': 42, 'status': status, 'user': {'id': 'u1'},
        'products': [{'id': 'p1', 'category': 'супы', 'quantity': 2},
                     {'id': 'p1', 'category': 'супы', 'quantity': 1},
                     {'id': 'p2', 'category': 'супы', 'quantity': 1}]}}


class ContractTests(unittest.TestCase):
    def test_closed_order_counts_each_product_and_category_once(self):
        keys = counter_keys(message())
        self.assertEqual(keys.product_ids, ('p1', 'p2'))
        self.assertEqual(keys.categories, ('супы',))
        self.assertEqual((keys.order_id, keys.user_id), ('42', 'u1'))

    def test_cancelled_does_not_count(self):
        self.assertIsNone(counter_keys(message('CANCELLED')))

    def test_different_order_id_rejected(self):
        value = message()
        value['payload']['id'] = 43
        with self.assertRaises(ValueError):
            counter_keys(value)

    def test_missing_category_rejected(self):
        value = message()
        del value['payload']['products'][0]['category']
        with self.assertRaises(ValueError):
            counter_keys(value)


if __name__ == '__main__':
    unittest.main()
