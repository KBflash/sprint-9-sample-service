"""Приём события STG в Data Vault и транзакционный outbox."""
import hashlib
import json

from order_contract import _required_id, counter_keys


def _canonical(message):
    return json.dumps(message, sort_keys=True, ensure_ascii=False, separators=(',', ':'))


def save_order(connection, message):
    """Атомарно записать DDS и одно событие для CDM при изменении заказа.

    `version` назначается при обработке. Для одного заказа входные сообщения
    должны поступать в хронологическом порядке: в контракте STG нет версии.
    """
    if message.get('object_type') != 'order' or not isinstance(message.get('payload'), dict):
        raise ValueError('Ожидалось событие заказа')
    payload = message['payload']
    order_id = _required_id(message.get('object_id'), 'object_id')
    if order_id != _required_id(payload.get('id'), 'payload.id'):
        raise ValueError('Идентификаторы заказа не совпадают')
    status = payload.get('status')
    if not isinstance(status, str) or not status:
        raise ValueError('Отсутствует статус заказа')
    if status == 'CLOSED':
        counter_keys(message)
    raw = _canonical(message)
    digest = hashlib.sha256(raw.encode('utf-8')).hexdigest()
    with connection:
        with connection.cursor() as cur:
            cur.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', ('order:' + order_id,))
            cur.execute('SELECT payload_hash, version FROM dds.order_revision WHERE order_id=%s', (order_id,))
            previous = cur.fetchone()
            if previous and previous[0] == digest:
                return previous[1], False
            version = previous[1] + 1 if previous else 1
            cur.execute('INSERT INTO dds.h_order(id,order_dt) VALUES (%s,%s) '
                        'ON CONFLICT(id) DO UPDATE SET order_dt=COALESCE(EXCLUDED.order_dt, dds.h_order.order_dt)',
                        (order_id, payload.get('date')))
            user = payload.get('user') or {}
            restaurant = payload.get('restaurant') or {}
            user_id = _required_id(user['id'], 'user.id') if user.get('id') is not None else None
            restaurant_id = _required_id(restaurant['id'], 'restaurant.id') if restaurant.get('id') is not None else None
            resources = []
            if user_id:
                resources.append(('user', user_id, user.get('name')))
            if restaurant_id:
                resources.append(('restaurant', restaurant_id, restaurant.get('name')))
            products = payload.get('products') or []
            if not isinstance(products, list):
                raise ValueError('Некорректный список продуктов')
            for product in products:
                if not isinstance(product, dict):
                    raise ValueError('Некорректный продукт')
                product_id = _required_id(product.get('id'), 'product.id')
                category = _required_id(product.get('category'), 'product.category')
                resources.append(('product', product_id, product.get('name')))
                resources.append(('category', category, None))
            for kind, identity, name in sorted(resources, key=lambda x: (x[0], x[1])):
                cur.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', (kind + ':' + identity,))
                cur.execute(f'INSERT INTO dds.h_{kind}(id) VALUES (%s) ON CONFLICT DO NOTHING', (identity,))
                if kind in ('user', 'product', 'restaurant') and name is not None:
                    table, key = f'dds.s_{kind}_names', f'{kind}_id'
                    cur.execute(f'SELECT name FROM {table} WHERE {key}=%s ORDER BY loaded_at DESC LIMIT 1', (identity,))
                    old = cur.fetchone()
                    if not old or old[0] != name:
                        cur.execute(f'INSERT INTO {table}({key},name) VALUES (%s,%s)', (identity, name))
            if user_id:
                cur.execute('INSERT INTO dds.l_order_user(order_id,user_id) VALUES (%s,%s) ON CONFLICT DO NOTHING', (order_id,user_id))
            for product in products:
                product_id, category = str(product['id']), str(product['category'])
                cur.execute('INSERT INTO dds.l_order_product(order_id,product_id) VALUES (%s,%s) ON CONFLICT DO NOTHING', (order_id,product_id))
                cur.execute('INSERT INTO dds.l_product_category(product_id,category_id) VALUES (%s,%s) ON CONFLICT DO NOTHING', (product_id,category))
                if restaurant_id:
                    cur.execute('INSERT INTO dds.l_product_restaurant(product_id,restaurant_id) VALUES (%s,%s) ON CONFLICT DO NOTHING', (product_id,restaurant_id))
            cur.execute('SELECT status FROM dds.s_order_status WHERE order_id=%s ORDER BY loaded_at DESC LIMIT 1', (order_id,))
            old_status = cur.fetchone()
            if not old_status or old_status[0] != status:
                cur.execute('INSERT INTO dds.s_order_status(order_id,status) VALUES (%s,%s)', (order_id,status))
            cur.execute('SELECT cost,payment FROM dds.s_order_cost WHERE order_id=%s ORDER BY loaded_at DESC LIMIT 1', (order_id,))
            old_cost = cur.fetchone()
            cost, payment = payload.get('cost'), payload.get('payment')
            if old_cost != (cost, payment):
                cur.execute('INSERT INTO dds.s_order_cost(order_id,cost,payment) VALUES (%s,%s,%s)', (order_id,cost,payment))
            cur.execute('INSERT INTO dds.order_revision(order_id,payload_hash,version) VALUES (%s,%s,%s) '
                        'ON CONFLICT(order_id) DO UPDATE SET payload_hash=EXCLUDED.payload_hash, version=EXCLUDED.version',
                        (order_id,digest,version))
            outgoing = {'order_id': order_id, 'version': version, 'order': message}
            cur.execute('INSERT INTO dds.outbox(order_id,version,payload) VALUES (%s,%s,%s::jsonb)',
                        (order_id,version,_canonical(outgoing)))
            return version, True
