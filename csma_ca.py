import heapq
import random

DATA_RATE = 54_000_000          # bits per second
PACKET_SIZE = 1024             # bytes
PACKET_INTERVAL = 0.005        # seconds
TRANSMISSION_TIME = PACKET_SIZE * 8 / DATA_RATE
PROPAGATION_DELAY = 3e-6       # seconds
RTS_SIZE = 20                  # bytes (for Part 3)
RTS_TIME = RTS_SIZE * 8 / DATA_RATE

# The simulated clock uses integer nanoseconds.
NS_PER_SECOND = 1_000_000_000
PACKET_INTERVAL_NS = round(PACKET_INTERVAL * NS_PER_SECOND)
TRANSMISSION_TIME_NS = round(TRANSMISSION_TIME * NS_PER_SECOND)
PROPAGATION_DELAY_NS = round(PROPAGATION_DELAY * NS_PER_SECOND)
SLOT_TIME_NS = 9_000
MIN_WINDOW = 16                # number of possible backoff slots
MAX_WINDOW = 1024
MAX_RETRIES = 10               # retries allowed after the initial attempt

# Process completions before generation, and generation before attempts.
FINISH, GENERATE, ATTEMPT = 0, 1, 2


class Node:
    def __init__(self, id, network):
        self.id = id
        self.network = network
        self.backoff_counter = 0
        self.packet_queue = []
        self.packets_generated = 0
        self.packets_sent = 0
        self.packets_dropped = 0
        self.busy_deferrals = 0
        self.working = False   # head packet is scheduled or transmitting

    def create_packet(self):
        self.packets_generated += 1
        packet = {
            "id": self.packets_generated,
            "source": self.id,
            "size": PACKET_SIZE,
            "generation_time": self.network.now
        }
        self.packet_queue.append(packet)
        self.start_next_packet()

    def start_next_packet(self):
        if self.packet_queue and not self.working:
            self.working = True
            self.network.schedule(0, ATTEMPT, self.send_data)

    def send_data(self):
        packet = self.packet_queue[0]
        if not self.network.transmit(self, packet):
            self.busy_deferrals += 1
            self.backoff()

    def backoff(self):
        self.backoff_counter += 1
        if self.backoff_counter > MAX_RETRIES:
            self.packets_dropped += 1
            self.remove_packet()
            return

        window = min(MIN_WINDOW * 2 ** (self.backoff_counter - 1),
                     MAX_WINDOW)
        slots = self.network.rng.randrange(1, window + 1)
        self.network.schedule(slots * SLOT_TIME_NS, ATTEMPT,
                              self.send_data)

    def transmission_finished(self, success):
        if success:
            self.packets_sent += 1
            self.remove_packet()
        else:
            self.backoff()

    def remove_packet(self):
        self.packet_queue.pop(0)
        self.backoff_counter = 0
        self.working = False
        self.start_next_packet()

    def run(self, num_packets):
        # Schedule generation independently of transmission/backoff.
        for i in range(num_packets):
            self.network.schedule(i * PACKET_INTERVAL_NS, GENERATE,
                                  self.create_packet)


class AccessPoint:
    def __init__(self):
        self.received_packets = 0
        self.received_bytes = 0
        self.packet_delays = []

    def receive_data(self, packet, reception_time):
        self.received_packets += 1
        self.received_bytes += packet["size"]
        self.packet_delays.append(reception_time - packet["generation_time"])


class Network:
    def __init__(self, ap, seed=42):
        self.ap = ap
        self.nodes = []
        self.channel_busy = False
        self.channel_start = None
        self.last_sensing_node = None
        self.collision_node_list = []
        self.transmitting_nodes = []
        self.collision_count = 0
        self.collided_transmissions = 0
        self.rng = random.Random(seed)

        self.now = 0
        self.events = []
        self.event_id = 0

    def add_node(self, node):
        self.nodes.append(node)

    def schedule(self, delay, priority, callback, *args):
        self.event_id += 1
        heapq.heappush(self.events, (self.now + delay, priority,
                                    self.event_id, callback, args))

    def run(self):
        while self.events:
            self.now, _, _, callback, args = heapq.heappop(self.events)
            callback(*args)

    def is_channel_busy(self):
        # Nodes cannot sense the signal until it has propagated.
        return (self.channel_busy and
                self.now - self.channel_start >= PROPAGATION_DELAY_NS)

    def transmit(self, node, packet):
        if self.is_channel_busy():
            return False

        if not self.channel_busy:
            self.channel_busy = True
            self.channel_start = self.now
        else:
            # Another node began transmitting inside the propagation window.
            if not self.collision_node_list:
                self.collision_count += 1
                self.collision_node_list.extend(self.transmitting_nodes)
            self.collision_node_list.append(node)

        self.last_sensing_node = node
        self.transmitting_nodes.append(node)
        self.schedule(TRANSMISSION_TIME_NS + PROPAGATION_DELAY_NS,
                      FINISH, self.finish_transmission, node, packet)
        return True

    def finish_transmission(self, node, packet):
        success = node not in self.collision_node_list
        if success:
            self.ap.receive_data(packet, self.now)
        else:
            self.collided_transmissions += 1

        self.transmitting_nodes.remove(node)

        # With equal packet durations, the last starter also finishes last.
        # Equal-time finishes are ordered by event_id.
        if node is self.last_sensing_node and not self.transmitting_nodes:
            self.channel_busy = False
            self.channel_start = None
            self.last_sensing_node = None
            self.collision_node_list.clear()

        # Notify the node of its own transmission result.
        node.transmission_finished(success)


def run_simulation(num_nodes, packets_per_node=200, seed=42):
    ap = AccessPoint()
    network = Network(ap, seed)

    for i in range(num_nodes):
        node = Node(i + 1, network)
        network.add_node(node)
        node.run(packets_per_node)

    network.run()

    # Measure at least the full offered-traffic interval, plus any drain time.
    elapsed = max(network.now, packets_per_node * PACKET_INTERVAL_NS) / NS_PER_SECOND
    generated = sum(node.packets_generated for node in network.nodes)
    dropped = sum(node.packets_dropped for node in network.nodes)
    deferrals = sum(node.busy_deferrals for node in network.nodes)
    throughput = ap.received_bytes * 8 / elapsed / 1e6
    average_delay = (sum(ap.packet_delays) / len(ap.packet_delays) / 1e6
                     if ap.packet_delays else None)

    assert generated == ap.received_packets + dropped
    assert not network.channel_busy and not network.collision_node_list
    assert all(not node.packet_queue for node in network.nodes)

    print(f"\n--- {num_nodes} node(s): CSMA/CA ---")
    print(f"Simulated time: {elapsed:.6f} s")
    print(f"Packets generated: {generated}")
    print(f"Packets received: {ap.received_packets}")
    print(f"Throughput: {throughput:.3f} Mbps")
    print(f"Average delay: {average_delay:.3f} ms" if average_delay is not None
          else "Average delay: N/A")
    print(f"Collisions: {network.collision_count}")
    print(f"Collided transmissions: {network.collided_transmissions}")
    print(f"Busy-channel deferrals: {deferrals}")
    print(f"Dropped packets: {dropped}")


if __name__ == "__main__":
    for num_nodes in (1, 5, 10):
        run_simulation(num_nodes)
