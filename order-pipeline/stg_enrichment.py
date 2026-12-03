"""Преобразование события заказа в контракт STG из учебного урока.

Формат ключей Valkey специально не задан: его необходимо проверить на данных
учебного источника. `catalog` предоставляет методы user, restaurant и product.
"""


def enrich_order(message, catalog):
    if message.get('object_type') != 'order' or not isinstance(message.get('payload'), dict):
        raise ValueError('Ожидалось событие заказа')
    object_id = message.get('object_id')
    if object_id is None:
        raise ValueError('Отсутствует object_id')
    payload = message['payload']
    user_id = payload['user']['id']
    restaurant_id = payload['restaurant']['id']
    user = catalog.user(user_id)
    restaurant = catalog.restaurant(restaurant_id)
    if not isinstance(user, dict) or not user.get('name'):
        raise ValueError('Пользователь не найден в словаре')
    if not isinstance(restaurant, dict) or not restaurant.get('name'):
        raise ValueError('Ресторан не найден в словаре')
    products = []
    items = payload['order_items']
    if not isinstance(items, list):
        raise ValueError('order_items должен быть списком')
    for item in items:
        product = catalog.product(restaurant_id, item['id'])
        if not isinstance(product, dict) or not product.get('category'):
            raise ValueError('Категория продукта не найдена в словаре')
        name = product.get('name') or item.get('name')
        if not name:
            raise ValueError('Имя продукта отсутствует')
        products.append({'id': item['id'], 'price': item['price'], 'quantity': item['quantity'],
                         'name': name, 'category': product['category']})
    return {'object_id': object_id, 'object_type': 'order', 'payload': {
        'id': object_id, 'date': payload['date'], 'cost': payload['cost'],
        'payment': payload['payment'], 'status': payload['final_status'],
        'user': {'id': user_id, 'name': user['name']},
        'restaurant': {'id': restaurant_id, 'name': restaurant['name']},
        'products': products}}
