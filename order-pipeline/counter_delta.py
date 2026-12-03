"""Разность вкладов одного заказа в счётчики CDM.

Модуль не хранит состояние и не определяет порядок сообщений. Вызывающая
сторона должна заблокировать строку состояния заказа, проверить версию и
атомарно записать результат вместе с новым состоянием.
"""
from collections import Counter
from typing import Dict, Optional, Tuple

from order_contract import CounterKeys

Key = Tuple[str, str]


def counter_delta(previous: Optional[CounterKeys], current: Optional[CounterKeys]
                  ) -> Tuple[Dict[Key, int], Dict[Key, int]]:
    """Вернуть изменения счётчиков продуктов и категорий при смене заказа.

    `None` означает, что заказ не учитывается в витрине. Один заказ даёт
    максимум единицу на пару пользователь-продукт и пользователь-категория.
    """
    if previous is not None and current is not None and previous.order_id != current.order_id:
        raise ValueError('Сравнивать можно только состояния одного заказа')
    products: Counter = Counter()
    categories: Counter = Counter()
    for state, sign in ((previous, -1), (current, 1)):
        if state is None:
            continue
        for product in set(state.product_ids):
            products[(state.user_id, product)] += sign
        for category in set(state.categories):
            categories[(state.user_id, category)] += sign
    return ({key: value for key, value in products.items() if value},
            {key: value for key, value in categories.items() if value})
