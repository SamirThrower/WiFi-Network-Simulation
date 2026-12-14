import time
import threading
import random

DATA_RATE = 54_000_000          # bits per second
PACKET_SIZE = 1024             # bytes
PACKET_INTERVAL = 0.005        # simulated seconds
TRANSMISSION_TIME = PACKET_SIZE * 8 / DATA_RATE
PROPAGATION_DELAY = 3e-6
RTS_SIZE = 20
RTS_TIME = RTS_SIZE * 8 / DATA_RATE

SLOT_TIME = 9e-6               # simulated seconds
CW_MIN = 16                    # contention window in slots
CW_MAX = 1024
TIME_SCALE = 100               # 1 simulated second = 100 real seconds


class Node:
    def __init__(self, id, network):
        self.id = id
        self.network = network
        self.backoff_counter = 0
        self.contention_window = CW_MIN
        self.packet_queue = []
        self.packets_generated = 0
        self.packets_sent = 0
        self.queue_condition = threading.Condition()
        self.generation_done = False

    def create_packet(self):
        with self.queue_condition:
            self.packets_generated += 1
            packet = {
                "id": self.packets_generated,
                "source": self.id,
                "size": PACKET_SIZE,
                "generation_time": time.perf_counter()
            }
            self.packet_queue.append(packet)
            self.queue_condition.notify()

    def backoff(self):
        self.backoff_counter += 1
        self.contention_window = min(self.contention_window * 2, CW_MAX)
        slots = random.randint(1, self.contention_window)
        time.sleep(slots * SLOT_TIME * TIME_SCALE)

    def send_data(self):
        with self.queue_condition:
            packet = self.packet_queue[0]

        result = self.network.transmit(packet)

        if result == "success":
            with self.queue_condition:
                self.packet_queue.pop(0)
            self.packets_sent += 1
            self.backoff_counter = 0
            self.contention_window = CW_MIN
        else:
            # Busy channel or collision: keep the packet and retry later.
            self.backoff()

    def transmission_loop(self):
        while True:
            with self.queue_condition:
                self.queue_condition.wait_for(
                    lambda: self.packet_queue or self.generation_done
                )
                if not self.packet_queue:
                    return

            self.send_data()

    def run(self, num_packets, start_barrier):
        # Packet generation and transmission run independently.
        worker = threading.Thread(target=self.transmission_loop)
        worker.start()
        start_barrier.wait()

        next_generation = self.network.start_time
        for i in range(num_packets):
            time.sleep(max(0, next_generation - time.perf_counter()))
            self.create_packet()
            next_generation += PACKET_INTERVAL * TIME_SCALE

        with self.queue_condition:
            self.generation_done = True
            self.queue_condition.notify_all()

        worker.join()


class AccessPoint:
    def __init__(self):
        self.received_packets = 0
        self.received_bytes = 0
        self.packet_delays = []

    def receive_data(self, packet):
        self.received_packets += 1
        self.received_bytes += packet["size"]
        delay = (time.perf_counter() - packet["generation_time"]) / TIME_SCALE
        self.packet_delays.append(delay)


class Network:
    def __init__(self, ap):
        self.ap = ap
        self.nodes = []
        self.channel_busy = False
        self.channel_lock = threading.Lock()
        self.channel_condition = threading.Condition(self.channel_lock)
        self.channel_visible_at = 0.0
        self.last_sensing_node = None
        self.active_transmissions = set()
        self.collision_node_list = []
        self.collision_count = 0
        self.collided_attempts = 0
        self.start_time = 0.0

    def add_node(self, node):
        self.nodes.append(node)

    def start(self):
        self.start_time = time.perf_counter()

    def is_channel_busy(self, now):
        # Called while holding channel_lock. The first signal takes time
        # to propagate, so other nodes can still sense an idle channel.
        return self.channel_busy and now >= self.channel_visible_at

    def transmit(self, packet):
        node_id = packet["source"]

        with self.channel_condition:
            now = time.perf_counter()

            if self.is_channel_busy(now):
                return "busy"

            if not self.channel_busy:
                self.channel_busy = True
                self.channel_visible_at = now + PROPAGATION_DELAY * TIME_SCALE
            else:
                # A second sender started inside the propagation window.
                if not self.collision_node_list:
                    self.collision_count += 1
                    self.collision_node_list.extend(self.active_transmissions)
                self.collision_node_list.append(node_id)

            self.active_transmissions.add(node_id)
            self.last_sensing_node = node_id

        # Do NOT hold the lock during the transmission.
        time.sleep((TRANSMISSION_TIME + PROPAGATION_DELAY) * TIME_SCALE)

        with self.channel_condition:
            collided = node_id in self.collision_node_list
            self.active_transmissions.remove(node_id)

            if collided:
                self.collided_attempts += 1
            else:
                self.ap.receive_data(packet)

            if node_id == self.last_sensing_node:
                # The last sender alone clears the channel, even if OS
                # scheduling causes it to finish before another sender.
                self.channel_condition.wait_for(
                    lambda: not self.active_transmissions
                )
                self.channel_busy = False
                self.last_sensing_node = None
                self.collision_node_list.clear()
            else:
                self.channel_condition.notify_all()

        return "collision" if collided else "success"


def run_simulation(num_nodes, packets_per_node):
    ap = AccessPoint()
    network = Network(ap)
    start_barrier = threading.Barrier(num_nodes, action=network.start)
    threads = []

    for i in range(num_nodes):
        node = Node(i + 1, network)
        network.add_node(node)

    for node in network.nodes:
        thread = threading.Thread(
            target=node.run,
            args=(packets_per_node, start_barrier)
        )
        threads.append(thread)

    for thread in threads:
        thread.start()

    for thread in threads:
        thread.join()

    elapsed = (time.perf_counter() - network.start_time) / TIME_SCALE
    throughput = ap.received_bytes * 8 / elapsed / 1e6
    avg_delay = sum(ap.packet_delays) / len(ap.packet_delays) if ap.packet_delays else 0
    generated = sum(node.packets_generated for node in network.nodes)

    print(f"\n--- CSMA/CA: {num_nodes} node(s) ---")
    print(f"Packets generated: {generated}")
    print(f"Packets received: {ap.received_packets}")
    print(f"Simulated duration: {elapsed:.6f} s")
    print(f"Throughput: {throughput:.4f} Mbps")
    print(f"Average packet delay: {avg_delay * 1000:.4f} ms")
    print(f"Collisions: {network.collision_count}")
    print(f"Collided transmission attempts: {network.collided_attempts}")
    print("Dropped packets: 0 (unlimited retries)")


if __name__ == "__main__":
    for num_nodes in (1, 5, 10):
        run_simulation(num_nodes, packets_per_node=20)
