"""Контракт заказа и ключи для витрин; без записи в БД и offset Kafka."""
from dataclasses import dataclass
from typing import Any, Mapping, Tuple


@dataclass(frozen=True)
class CounterKeys:
    order_id: str
    user_id: str
    product_ids: Tuple[str, ...]
    categories: Tuple[str, ...]


def _required_id(value: Any, field: str) -> str:
    if isinstance(value, bool) or not isinstance(value, (str, int)) or not str(value).strip():
        raise ValueError(f'Некорректное поле {field}')
    return str(value)


def counter_keys(message: Mapping[str, Any]) -> CounterKeys | None:
    """Уникальные продукты и категории закрытого заказа.

    Повторные сообщения и изменение учтённого заказа требуют отдельной
    транзакционной логики в базе; этот модуль её не реализует.
    """
    if message.get('object_type') != 'order':
        raise ValueError('Неизвестный тип объекта')
    payload = message.get('payload')
    if not isinstance(payload, Mapping):
        raise ValueError('Отсутствует payload заказа')
    object_id = _required_id(message.get('object_id'), 'object_id')
    order_id = _required_id(payload.get('id'), 'payload.id')
    if object_id != order_id:
        raise ValueError('Идентификаторы заказа не совпадают')
    status = payload.get('status')
    if not isinstance(status, str) or not status:
        raise ValueError('Отсутствует статус заказа')
    if status != 'CLOSED':
        return None
    user = payload.get('user')
    if not isinstance(user, Mapping):
        raise ValueError('Отсутствует пользователь')
    user_id = _required_id(user.get('id'), 'user.id')
    products = payload.get('products')
    if not isinstance(products, list):
        raise ValueError('Отсутствует список продуктов')
    ids, categories = set(), set()
    for product in products:
        if not isinstance(product, Mapping):
            raise ValueError('Некорректный продукт')
        ids.add(_required_id(product.get('id'), 'product.id'))
        category = product.get('category')
        if not isinstance(category, str) or not category.strip():
            raise ValueError('Отсутствует категория продукта')
        categories.add(category)
    return CounterKeys(order_id, user_id, tuple(sorted(ids)), tuple(sorted(categories)))
