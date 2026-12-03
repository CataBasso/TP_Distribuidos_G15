import os

from .messages import encode as _encode_custom, decode as _decode_custom
from . import external_serializer as _custom
from .literal import loads as _text_loads_str

#Dos formatos independientes:
#  INTERNAL_CODEC  -> mensajes entre etapas por RabbitMQ  (custom = protocolo propio, rápido | text)
#  STATE_FORMAT    -> WAL, snapshot y spool en disco       (text = legible con cat/less | custom)
CODEC = os.environ.get("INTERNAL_CODEC", "custom").strip().lower()
STATE_CODEC = os.environ.get("STATE_FORMAT", "text").strip().lower()
for _name, _value in (("INTERNAL_CODEC", CODEC), ("STATE_FORMAT", STATE_CODEC)):
    if _value not in ("text", "custom"):
        raise ValueError(f"{_name} inválido: {_value!r} (text | custom)")

#Modo "text": el valor se escribe tal cual lo imprime Python (repr) y se lee con `literal.loads` (lector propio de
#literales, sin ast ni eval: nunca ejecuta código). Conserva tuplas, bytes, sets, claves int y None.
def _text_loads(data):
    return _text_loads_str(data)

#Serializa un mensaje interno para publicarlo en RabbitMQ
def serialize(message):
    if CODEC == "custom":
        return _encode_custom(message)
    return repr(message).encode("utf-8")

#Deserializa una publicación recibida de RabbitMQ (sólo bytes producidos por nuestros servicios)
def deserialize(body):
    if CODEC == "custom":
        return _decode_custom(body)
    try:
        message = _text_loads(body)
    except Exception as exc:           # cuerpo corrupto: se informa igual que el codec propio (ValueError)
        raise ValueError(f"mensaje interno ilegible: {exc}") from exc
    if not isinstance(message, dict) or "type" not in message:
        raise ValueError("mensaje interno inválido")
    return message


#Serializa un registro del WAL/snapshot/spool (el marco largo|crc lo pone `common.ft.journal`)
def dump_record(record):
    if STATE_CODEC == "custom":
        return _custom.serialize_value(record)
    return repr(record).encode("utf-8")

#Inversa de `dump_record`
def load_record(payload):
    if STATE_CODEC == "custom":
        return _custom.deserialize_value(payload)
    return _text_loads(payload)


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
