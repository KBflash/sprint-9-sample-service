"""Транзакционный прототип CDM для локальной проверки идеи.

Для урока потребуются подтверждённые DDL, контракт выходного события DDS,
Kafka consumer и способ устанавливать порядок изменений одного заказа.
"""
import json
from dataclasses import asdict

from counter_delta import counter_delta
from order_contract import CounterKeys, counter_keys


def _state(value):
    if value is None:
        return None
    return CounterKeys(value['order_id'], value['user_id'],
                       tuple(value['product_ids']), tuple(value['categories']))


def apply_order(connection, message):
    """Атомарно заменить вклад заказа. Commit offset выполняет вызывающая сторона.

    При равных payload повтор не меняет счётчики. События должны приходить
    в порядке изменения заказа: в исходном контракте версия не подтверждена.
    """
    current = counter_keys(message)
    order_id = str(message['object_id'])
    with connection:
        with connection.cursor() as cur:
            cur.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', (order_id,))
            cur.execute('INSERT INTO cdm_prototype.order_state(order_id) VALUES (%s) '
                        'ON CONFLICT (order_id) DO NOTHING', (order_id,))
            cur.execute('SELECT contribution FROM cdm_prototype.order_state '
                        'WHERE order_id = %s FOR UPDATE', (order_id,))
            previous = _state(cur.fetchone()[0])
            product_changes, category_changes = counter_delta(previous, current)
            for table, column, changes in (
                ('product_counter', 'product_id', product_changes),
                ('category_counter', 'category_name', category_changes),
            ):
                for (user_id, item_id), change in changes.items():
                    if change == 1:
                        cur.execute(f'INSERT INTO cdm_prototype.{table}(user_id, {column}, order_cnt) '
                                    f'VALUES (%s, %s, 1) ON CONFLICT (user_id, {column}) '
                                    f'DO UPDATE SET order_cnt = cdm_prototype.{table}.order_cnt + 1',
                                    (user_id, item_id))
                    elif change == -1:
                        cur.execute(f'DELETE FROM cdm_prototype.{table} '
                                    f'WHERE user_id=%s AND {column}=%s AND order_cnt=1',
                                    (user_id, item_id))
                        if not cur.rowcount:
                            cur.execute(f'UPDATE cdm_prototype.{table} SET order_cnt=order_cnt-1 '
                                        f'WHERE user_id=%s AND {column}=%s AND order_cnt>1',
                                        (user_id, item_id))
                            if not cur.rowcount:
                                raise ValueError('Не найден прежний вклад заказа в счётчик')
                    else:
                        raise ValueError('Некорректное изменение счётчика')
            payload = json.dumps(asdict(current)) if current is not None else None
            cur.execute('UPDATE cdm_prototype.order_state SET contribution=%s::jsonb WHERE order_id=%s',
                        (payload, order_id))
