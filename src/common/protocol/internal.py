import os
import pickle

from .messages import encode as _encode_custom, decode as _decode_custom
from . import external_serializer as _custom

CODEC = os.environ.get("INTERNAL_CODEC", "pickle").strip().lower()
if CODEC not in ("pickle", "custom"):
    raise ValueError(f"INTERNAL_CODEC inválido: {CODEC!r} (pickle | custom)")

_PROTOCOL = 5

#Serializa un mensaje interno para publicarlo en RabbitMQ
def serialize(message):
    if CODEC == "custom":
        return _encode_custom(message)
    return pickle.dumps(message, protocol=_PROTOCOL)

#Deserializa una publicación recibida de RabbitMQ (sólo bytes producidos por nuestros servicios)
def deserialize(body):
    if CODEC == "custom":
        return _decode_custom(body)
    try:
        message = pickle.loads(body)
    except Exception as exc:           # cuerpo corrupto: se informa igual que el codec propio (ValueError)
        raise ValueError(f"mensaje interno ilegible: {exc}") from exc
    if not isinstance(message, dict) or "type" not in message:
        raise ValueError("mensaje interno inválido")
    return message


#Serializa un registro del WAL/snapshot/spool (el marco largo|crc lo pone `common.ft.journal`)
def dump_record(record):
    if CODEC == "custom":
        return _custom.serialize_value(record)
    return pickle.dumps(record, protocol=_PROTOCOL)

#Inversa de `dump_record`
def load_record(payload):
    if CODEC == "custom":
        return _custom.deserialize_value(payload)
    return pickle.loads(payload)


def serialize_article(article, client_id, batch_id, origin=0):
    return serialize({
        "type": "article",
        "client_id": tuple(client_id),
        "batch_id": batch_id,
        "origin": origin,
        "article": article,
    })


def deserialize_article(body):
    message = deserialize(body)
    if message["type"] != "article":
        raise ValueError("se esperaba un mensaje ARTICLE")
    return message["article"]


def serialize_eof(client_id, origin=0, stage=None):
    message = {
        "type": "eof",
        "client_id": tuple(client_id),
        "origin": origin,
    }
    if stage is not None:
        message["stage"] = stage
    return serialize(message)


def serialize_abort(client_id):
    return serialize({
        "type": "abort",
        "client_id": tuple(client_id),
    })
