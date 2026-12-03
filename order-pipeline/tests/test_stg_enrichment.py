import unittest

from order_contract import counter_keys
from stg_enrichment import enrich_order


class Catalog:
    def user(self, user_id):
        return {'name': 'Пользователь'} if user_id == 'u1' else None

    def restaurant(self, restaurant_id):
        return {'name': 'Ресторан'} if restaurant_id == 'r1' else None

    def product(self, restaurant_id, product_id):
        return {'name': 'Блюдо', 'category': 'Категория'} if (restaurant_id, product_id) == ('r1', 'p1') else None


def raw_order():
    return {'object_id': 12, 'object_type': 'order', 'payload': {
        'date': '2022-11-19 16:06:36', 'cost': 100, 'payment': 100,
        'final_status': 'CLOSED', 'user': {'id': 'u1'}, 'restaurant': {'id': 'r1'},
        'order_items': [{'id': 'p1', 'price': 100, 'quantity': 1}]}}


class EnrichmentTests(unittest.TestCase):
    def test_enriched_order_is_accepted_by_downstream_contract(self):
        result = enrich_order(raw_order(), Catalog())
        self.assertEqual(result['payload']['id'], 12)
        self.assertEqual(result['payload']['status'], 'CLOSED')
        self.assertEqual(result['payload']['products'][0]['category'], 'Категория')
        self.assertTrue(counter_keys(result))

    def test_missing_dictionary_entry_fails_instead_of_fabricating_data(self):
        message = raw_order()
        message['payload']['order_items'][0]['id'] = 'unknown'
        with self.assertRaisesRegex(ValueError, 'Категория'):
            enrich_order(message, Catalog())

    def test_missing_user_fails(self):
        message = raw_order()
        message['payload']['user']['id'] = 'unknown'
        with self.assertRaisesRegex(ValueError, 'Пользователь'):
            enrich_order(message, Catalog())
