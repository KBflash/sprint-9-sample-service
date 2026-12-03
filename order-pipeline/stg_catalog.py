"""Каталог словарей Valkey. Формат и шаблоны ключей требуют сверки с курсом."""
import json
import os

import redis


class RedisCatalog:
    def __init__(self, client, user_key, restaurant_key):
        self.client = client
        self.user_key = user_key
        self.restaurant_key = restaurant_key

    @classmethod
    def from_env(cls):
        tls = os.getenv('REDIS_TLS', 'true').lower() == 'true'
        options = {'host': os.environ['REDIS_HOST'], 'port': int(os.getenv('REDIS_PORT', '6379')),
                   'password': os.getenv('REDIS_PASSWORD'), 'ssl': tls,
                   'decode_responses': True, 'socket_timeout': 10}
        if tls:
            options['ssl_ca_certs'] = os.environ['REDIS_CA_FILE']
        return cls(redis.Redis(**options), os.getenv('REDIS_USER_KEY', 'user:{id}'),
                   os.getenv('REDIS_RESTAURANT_KEY', 'restaurant:{id}'))

    def _get(self, key):
        value = self.client.get(key)
        return json.loads(value) if value is not None else None

    def user(self, user_id):
        return self._get(self.user_key.format(id=user_id))

    def restaurant(self, restaurant_id):
        return self._get(self.restaurant_key.format(id=restaurant_id))

    def product(self, restaurant_id, product_id):
        restaurant = self.restaurant(restaurant_id) or {}
        for product in restaurant.get('menu', []):
            if str(product.get('id')) == str(product_id):
                return product
        return None
