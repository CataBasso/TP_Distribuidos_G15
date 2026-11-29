from collections import deque

import pytest

from supervisor import messages
from supervisor.election import Election, ELECTING, IDLE, WAITING_COORDINATOR

ELECTION_TIMEOUT = 2.0
COORDINATOR_TIMEOUT = 5.0


def make(supervisor_id, peer_ids):
    sent = []
    election = Election(supervisor_id, {p: f"supervisor_{p}" for p in peer_ids},
                        ELECTION_TIMEOUT, COORDINATOR_TIMEOUT,
                        send=lambda peer_id, message: sent.append((peer_id, message)))
    return election, sent


# ------------------------------------------------------------------ una sola elección

def test_the_highest_id_proclaims_itself_without_asking_anyone():
    election, sent = make(2, [0, 1])
    election.start_election(now=0.0)
    assert election.is_leader() and election.state == IDLE
    assert sent == [(0, messages.coordinator(2)), (1, messages.coordinator(2))]


def test_a_lower_id_asks_only_the_higher_ones():
    election, sent = make(0, [1, 2])
    election.start_election(now=10.0)
    assert election.state == ELECTING and election.deadline == 10.0 + ELECTION_TIMEOUT
    assert sent == [(1, messages.election(0)), (2, messages.election(0))]
    assert not election.is_leader()


def test_nobody_answers_so_it_proclaims_itself_when_the_timeout_expires():
    election, sent = make(0, [1, 2])
    election.start_election(now=0.0)
    sent.clear()
    election.tick(now=ELECTION_TIMEOUT - 0.1)
    assert not election.is_leader() and sent == []
    election.tick(now=ELECTION_TIMEOUT)
    assert election.is_leader()
    assert sent == [(1, messages.coordinator(0)), (2, messages.coordinator(0))]


def test_an_ok_makes_it_wait_for_the_coordinator_and_then_retry():
    election, sent = make(0, [1, 2])
    election.start_election(now=0.0)
    election.on_message(messages.ok(2), now=0.5)
    assert election.state == WAITING_COORDINATOR
    assert election.deadline == 0.5 + COORDINATOR_TIMEOUT
    sent.clear()
    election.tick(now=0.5 + COORDINATOR_TIMEOUT - 0.1)
    assert sent == []
    election.tick(now=0.5 + COORDINATOR_TIMEOUT)
    assert election.state == ELECTING
    assert sent == [(1, messages.election(0)), (2, messages.election(0))]


def test_an_ok_outside_an_election_is_ignored():
    election, _ = make(0, [1, 2])
    election.on_message(messages.ok(2), now=1.0)
    assert election.state == IDLE


def test_election_from_a_lower_id_is_answered_and_starts_its_own_election():
    election, sent = make(1, [0, 2])
    election.on_message(messages.election(0), now=1.0)
    assert sent == [(0, messages.ok(1)), (2, messages.election(1))]
    assert election.state == ELECTING


def test_coordinator_from_a_higher_id_is_accepted():
    election, sent = make(1, [0, 2])
    election.on_message(messages.coordinator(2), now=1.0)
    assert election.leader == 2 and not election.is_leader()
    assert election.state == IDLE and election.deadline is None and sent == []


def test_coordinator_from_a_lower_id_is_ignored_and_starts_an_election():
    election, sent = make(1, [0, 2])
    election.on_message(messages.coordinator(0), now=1.0)
    assert election.leader is None
    assert sent == [(2, messages.election(1))]


# ------------------------------------------------------------------ el líder

def make_leader(supervisor_id=1, peer_ids=(0, 2)):
    election, sent = make(supervisor_id, list(peer_ids))
    election.start_election(now=0.0)
    election.tick(now=ELECTION_TIMEOUT)             # nadie mayor contesta: se proclama
    assert election.is_leader()
    sent.clear()
    return election, sent


@known_limitation
def test_a_leader_that_gets_an_election_answers_and_announces_itself_again():
    leader, sent = make_leader()
    leader.on_message(messages.election(0), now=3.0)
    assert sent == [(0, messages.ok(1)), (0, messages.coordinator(1))]
    assert leader.is_leader() and leader.state == IDLE      # sin empezar otra elección


@known_limitation
def test_the_leader_announces_itself_periodically():
    leader, sent = make_leader()
    every = COORDINATOR_TIMEOUT / 2
    start = ELECTION_TIMEOUT
    leader.tick(now=start + every - 0.1)
    assert sent == []
    leader.tick(now=start + every)
    assert sent == [(0, messages.coordinator(1)), (2, messages.coordinator(1))]
    sent.clear()
    leader.tick(now=start + every + 0.1)
    assert sent == []
    leader.tick(now=start + 2 * every)
    assert len(sent) == 2


def test_a_follower_never_announces():
    election, sent = make(0, [1, 2])
    election.on_message(messages.coordinator(2), now=0.0)
    election.tick(now=100.0)
    assert sent == []


# ------------------------------------------------------------------ varios Supervisores

class Net:
    """N Supervisores conectados por una red simulada con reloj controlado."""

    def __init__(self, ids=(0, 1, 2)):
        self.ids = ids
        self.now = 0.0
        self.queue = deque()
        self.alive = {}
        self.partitioned = False

    def start(self, supervisor_id):
        peers = {p: f"supervisor_{p}" for p in self.ids if p != supervisor_id}
        self.alive[supervisor_id] = Election(
            supervisor_id, peers, ELECTION_TIMEOUT, COORDINATOR_TIMEOUT,
            send=lambda dst, message: self.queue.append((dst, message)))
        self.alive[supervisor_id].start_election(self.now)

    def deliver(self):
        while self.queue:
            dst, message = self.queue.popleft()
            if not self.partitioned and dst in self.alive:
                self.alive[dst].on_message(message, self.now)

    def run(self, seconds, step=0.1):
        end = self.now + seconds
        while self.now < end:
            self.now = round(self.now + step, 6)
            for election in list(self.alive.values()):
                election.tick(self.now)
            self.deliver()

    def leaders(self):
        return {i: e.leader for i, e in sorted(self.alive.items())}


def boot():
    net = Net()
    for i in net.ids:
        net.start(i)
    net.deliver()
    net.run(10)
    return net


def test_three_supervisors_agree_on_the_highest_id_at_startup():
    assert boot().leaders() == {0: 2, 1: 2, 2: 2}


def test_when_the_leader_dies_the_next_highest_takes_over():
    net = boot()
    del net.alive[2]
    for i in (0, 1):                                # sus monitores declararon caído al líder
        net.alive[i].start_election(net.now)
    net.deliver()
    net.run(10)
    assert net.leaders() == {0: 1, 1: 1}


def test_the_highest_id_takes_the_leadership_back_when_it_returns():
    net = boot()
    del net.alive[2]
    for i in (0, 1):
        net.alive[i].start_election(net.now)
    net.deliver()
    net.run(10)
    net.start(2)
    net.deliver()
    net.run(10)
    assert net.leaders() == {0: 2, 1: 2, 2: 2}


def test_only_one_supervisor_left_leads_alone():
    net = boot()
    del net.alive[2]
    del net.alive[1]
    net.alive[0].start_election(net.now)
    net.deliver()
    net.run(10)
    assert net.leaders() == {0: 0}

