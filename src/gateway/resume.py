import threading
from common.logger import logger
from common.logger.logger import LogResult
from common.protocol import error_message, welcome_message

from .session import ClientSession


CLAIM_WAIT = 5.0      # segundos que se espera a un RESUME que quedó a medias al vencer el plazo


class ResumeManager:

    #Carga del journal las sesiones que esperan reanudar y detecta cuáles ya tenían todos sus EOF de resultados
    def __init__(self, gw, grace: float):
        self.gw = gw
        self.grace = grace
        self.unresumed = set(gw.journal.sessions)
        self.complete = set()
        for n, rec in gw.journal.sessions.items():
            for query, origins in rec["reof"].items():
                for origin in origins:
                    if gw.tracker.add((gw.gw_id, n), query, origin):
                        self.complete.add(n)
        # Protege la carrera entre reanudar y descartar una misma sesión: el descarte tarda (abre una
        # conexión a RabbitMQ para avisar el abort) y un RESUME que llega en ese lapso no debe reanudarla.
        # La Condition despierta a wait_and_drop cada vez que cambia el conjunto de sesiones pendientes
        self._lock = threading.Lock()
        self._changed = threading.Condition(self._lock)
        self.dropping = set()      # sesiones que se están abortando: un RESUME tardío se rechaza
        self.claimed = set()       # sesiones con un RESUME en curso: wait_and_drop no las descarta

    #Atiende RESUME: valida, reemplaza la sesión vieja, le pasa los resultados sin confirmar y responde WELCOME
    def resume(self, conn, provisional: ClientSession, message: dict):
        gw = self.gw
        gw_id, n = message["client_id"]
        rec = gw.journal.sessions.get(n)
        with self._lock:
            if n in self.dropping:                   # se está abortando (venció RESUME_GRACE): ya no se reanuda
                rec = None
            elif gw_id == gw.gw_id and rec is not None:
                self.claimed.add(n)                  # reservada: wait_and_drop ya no la descarta
        if gw_id != gw.gw_id or rec is None:
            provisional.send(error_message("unknown_session", f"sesión {gw_id}.{n} desconocida",
                                           (gw_id, n)))
            return None
        gw.journal.close(provisional.n)             
        with gw._sessions_lock:
            old = gw._sessions.pop(n, None)
            gw._sessions.pop(provisional.n, None)
            session = ClientSession(conn, (gw_id, n))
            gw._sessions[n] = session
        if old is not None and old is not provisional:
            old.superseded = True
            session.pending.update(old.pending)    
            old.pending.clear()
            session.eofs.extend(old.eofs)
            old.eofs.clear()
            old.close()
        session.eof_sent = rec["eof"] is not None
        with self._changed:                          # recién ahora: los resultados ya tienen a quién ir
            self.unresumed.discard(n)
            self.claimed.discard(n)
            self._changed.notify_all()
        session.send(welcome_message(session.client_id, next_batch=rec["next"],
                                     eof_sent=session.eof_sent, resumed=True))
        for out in session.unconfirmed():            # resultados enviados que el cliente nunca confirmó
            session.send(out)
        logger.info("session_resumed", LogResult.success, "client_id", session.client_id,
                    "next_batch", rec["next"], "eof", rec["eof"])
        return session

    #Si los EOF ya estaban completos antes de caer, manda el DONE apenas el cliente reanuda
    def maybe_done(self, session: ClientSession) -> None:
        if session.n in self.complete:
            self.gw.results.send_done(session)

    #Espera hasta RESUME_GRACE (o hasta que vuelvan todas) y descarta las sesiones que no volvieron
    def wait_and_drop(self) -> None:
        gw = self.gw
        with self._changed:
            self._changed.wait_for(lambda: not self.unresumed or gw._stop.is_set(), timeout=self.grace)
        for n in list(self.unresumed):
            if gw._stop.is_set():
                return
            self._drop(n)
        # un RESUME que llegó justo al vencer el plazo: se espera a que registre la sesión antes de
        # empezar a repartir resultados (si no, los de esa sesión no tendrían a quién ir)
        with self._changed:
            self._changed.wait_for(lambda: not (self.unresumed & self.claimed) or gw._stop.is_set(),
                                   timeout=CLAIM_WAIT)

    #Despierta a wait_and_drop (al detener el Gateway)
    def wake(self) -> None:
        with self._changed:
            self._changed.notify_all()

    #Aborta una sesión no reanudada y la borra del journal
    def _drop(self, n: int) -> None:
        gw = self.gw
        cid = (gw.gw_id, n)
        with self._lock:
            if n not in self.unresumed or n in self.claimed:   # el cliente reanudó justo antes: no se descarta
                return
            self.dropping.add(n)
        logger.warning("session_not_resumed", LogResult.fail, "client_id", cid)
        session = ClientSession(None, cid)
        try:
            gw._abort(session, None)
        finally:
            gw.journal.close(n)
            gw.tracker.forget(cid)
            with self._changed:
                self.unresumed.discard(n)
                self._changed.notify_all()