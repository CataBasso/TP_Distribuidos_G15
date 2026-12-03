
from . import messages

IDLE = "IDLE"                         
ELECTING = "ELECTING"                 
WAITING_COORDINATOR = "WAITING"        

#Elección de líder Bully entre los Supervisores (gana el de id más alto que esté vivo).
#- ELECTION: se manda a los de id mayor; si alguno contesta OK, se espera su COORDINATOR.
#- Si nadie mayor contesta a tiempo, uno se proclama líder y lo anuncia con COORDINATOR.
#- El líder se vuelve a anunciar periódicamente, así un Supervisor que vuelve se entera de quién manda.
#No hace I/O: recibe el tiempo (now) y una función send, así se puede probar sin red.
class Election:

    def __init__(self, supervisor_id, peers, election_timeout, coordinator_timeout, send):
        self.id = supervisor_id
        self.peers = peers                         
        self.election_timeout = election_timeout
        self.coordinator_timeout = coordinator_timeout
        self.send = send                         
        self.state = IDLE
        self.leader = None                      
        self.deadline = None                       
        self.next_announce = 0.0                  

    #Inicia una elección: si no hay nadie con id mayor, gana directo; si no, les pregunta y espera
    def start_election(self, now):
        self.state = ELECTING
        higher_peers = self._higher_peers()
        if not higher_peers:
            self._become_leader(now)
        else:
            self.deadline = now + self.election_timeout
            for peer_id in higher_peers:
                self.send(peer_id, messages.election(self.id))
    
    #Procesa ELECTION, OK y COORDINATOR. Un líder que recibe ELECTION contesta OK y se reanuncia, sin reelegir
    def on_message(self, message, now):
        if message['type'] == messages.ELECTION:
            self.send(message['id'], messages.ok(self.id))
            if self.is_leader() and self.state == IDLE:
                self.send(message['id'], messages.coordinator(self.id))
            else:
                self.start_election(now)
        elif message['type'] == messages.OK and self.state == ELECTING:
            self.state = WAITING_COORDINATOR
            self.deadline = now + self.coordinator_timeout
        elif message['type'] == messages.COORDINATOR:
            if message['id'] >= self.id:
                self.state = IDLE
                self.deadline = None
                self.leader = message['id']
            else:
                self.start_election(now)
        
 
    #Se llama periódicamente: vence esperas (sin respuesta -> líder; sin COORDINATOR -> otra elección) y reanuncia
    def tick(self, now):
        if self.state == ELECTING and now >= self.deadline:
            self._become_leader(now)
        if self.state == WAITING_COORDINATOR and now >= self.deadline:
            self.start_election(now)
        if self.is_leader() and self.state == IDLE and now >= self.next_announce:
            self._announce(now)
            
    def is_leader(self):
        return self.leader == self.id

    def _higher_peers(self):
        higher_peers = []
        for peer_id in self.peers:
            if peer_id > self.id:
                higher_peers.append(peer_id)
        return higher_peers

    def _become_leader(self, now):
        self.leader = self.id
        self.state = IDLE
        self.deadline = None
        self._announce(now)

    #Manda COORDINATOR a todos y programa el próximo anuncio (cada coordinator_timeout / 2)
    def _announce(self, now):
        for peer_id in self.peers:
            self.send(peer_id, messages.coordinator(self.id))
        self.next_announce = now + self.coordinator_timeout / 2
