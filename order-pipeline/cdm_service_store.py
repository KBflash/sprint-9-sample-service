"""Транзакционная обработка выходного события DDS в двух витринах."""
import json
from dataclasses import asdict

from counter_delta import counter_delta
from order_contract import CounterKeys, counter_keys


def apply_event(connection, event):
    message = event['order']
    order_id = str(event['order_id'])
    version = event['version']
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        raise ValueError('Некорректная версия события')
    if order_id != str(message['object_id']):
        raise ValueError('Идентификаторы заказа не совпадают')
    current = counter_keys(message)
    with connection:
        with connection.cursor() as cur:
            cur.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', ('cdm:' + order_id,))
            cur.execute('SELECT version,contribution FROM cdm.order_state WHERE order_id=%s FOR UPDATE', (order_id,))
            record = cur.fetchone()
            if record and version <= record[0]:
                return False
            previous = None
            if record and record[1]:
                v = record[1]
                previous = CounterKeys(v['order_id'], v['user_id'], tuple(v['product_ids']), tuple(v['categories']))
            products, categories = counter_delta(previous, current)
            # Сортировка ключей обеспечивает единый порядок блокировок для разных заказов.
            for table, column, changes in (('user_product_counters', 'product_id', products),
                                           ('user_category_counters', 'category_id', categories)):
                for (user_id, item_id), delta in sorted(changes.items()):
                    if delta > 0:
                        cur.execute(f'INSERT INTO cdm.{table}(user_id,{column},order_cnt) VALUES (%s,%s,1) '
                                    f'ON CONFLICT(user_id,{column}) DO UPDATE SET order_cnt=cdm.{table}.order_cnt+1', (user_id,item_id))
                    else:
                        cur.execute(f'DELETE FROM cdm.{table} WHERE user_id=%s AND {column}=%s AND order_cnt=1', (user_id,item_id))
                        if not cur.rowcount:
                            cur.execute(f'UPDATE cdm.{table} SET order_cnt=order_cnt-1 '
                                        f'WHERE user_id=%s AND {column}=%s AND order_cnt>1', (user_id,item_id))
                            if not cur.rowcount:
                                raise ValueError('Предыдущий вклад заказа отсутствует')
            if current is not None:
                for product in message['payload']['products']:
                    cur.execute('UPDATE cdm.user_product_counters SET product_name=%s WHERE user_id=%s AND product_id=%s',
                                (product.get('name'), current.user_id, str(product['id'])))
                    cur.execute('UPDATE cdm.user_category_counters SET category_name=%s WHERE user_id=%s AND category_id=%s',
                                (product['category'], current.user_id, product['category']))
            contribution = json.dumps(asdict(current)) if current is not None else None
            cur.execute('INSERT INTO cdm.order_state(order_id,version,contribution) VALUES (%s,%s,%s::jsonb) '
                        'ON CONFLICT(order_id) DO UPDATE SET version=EXCLUDED.version, contribution=EXCLUDED.contribution',
                        (order_id,version,contribution))
            return True
