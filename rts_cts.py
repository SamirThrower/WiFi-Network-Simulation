import time
import threading
import random

DATA_RATE = 54_000_000          # bits per second
PACKET_SIZE = 1024              # bytes
PACKET_INTERVAL = 0.005         # simulated seconds
TRANSMISSION_TIME = PACKET_SIZE * 8 / DATA_RATE
PROPAGATION_DELAY = 3e-6         # simulated seconds
RTS_SIZE = 20                   # bytes
RTS_TIME = RTS_SIZE * 8 / DATA_RATE
CTS_SIZE = 14                   # bytes (assumed CTS frame size)
CTS_TIME = CTS_SIZE * 8 / DATA_RATE

SLOT_TIME = 9e-6                # simulated seconds
MIN_WINDOW = 16                 # slots
MAX_WINDOW = 1024               # slots
TIME_SCALE = 50                 # wall-clock seconds per simulated second


class Node:
    def __init__(self, id, network, rts_cts=False):
        self.id = id
        self.network = network
        self.rts_cts = rts_cts
        self.backoff_counter = 0
        self.packet_queue = []
        self.packets_generated = 0
        self.queue_ready = threading.Condition()
        self.generation_done = False

    def create_packet(self, generation_time):
        with self.queue_ready:
            self.packets_generated += 1
            packet = {
                "packet_id": self.packets_generated,
                "node_id": self.id,
                "size": PACKET_SIZE,
                "generation_time": generation_time
            }
            self.packet_queue.append(packet)
            self.queue_ready.notify()

    def send_data(self):
        with self.queue_ready:
            packet = self.packet_queue[0]

        self.csma_ca(packet)

        # csma_ca only returns after successful delivery.
        with self.queue_ready:
            self.packet_queue.pop(0)

    def csma_ca(self, packet):
        while True:
            # transmit checks carrier state and registers the attempt atomically.
            if self.rts_cts:
                result = self.send_rts(packet)
            else:
                result = self.network.transmit(self, packet)

            if result == "success":
                self.backoff_counter = 0
                return

            # Either the channel was busy or a collision occurred.
            self.backoff()

    def send_rts(self, packet):
        # Contend using a short RTS frame instead of a data packet.
        result = self.network.transmit(self, packet, rts=True)
        if result != "cts":
            return result

        # The AP has granted permission; no new contention is needed.
        return self.network.transmit_reserved_data(self, packet)

    def backoff(self):
        self.backoff_counter += 1
        window = min(MAX_WINDOW,
                     MIN_WINDOW * 2 ** min(self.backoff_counter, 6))
        slots = random.randint(1, window)
        time.sleep(slots * SLOT_TIME * TIME_SCALE)

    def finish_generation(self):
        with self.queue_ready:
            self.generation_done = True
            self.queue_ready.notify()

    def run(self):
        while True:
            with self.queue_ready:
                self.queue_ready.wait_for(
                    lambda: self.packet_queue or self.generation_done
                )
                if not self.packet_queue:
                    return

            self.send_data()


class AccessPoint:
    def __init__(self):
        self.received_packets = 0
        self.received_bytes = 0
        self.packet_delays = []
        self.cts_sent = 0

    def send_cts(self, node_id):
        # Called only after the network successfully receives an RTS.
        self.cts_sent += 1
        time.sleep((CTS_TIME + PROPAGATION_DELAY) * TIME_SCALE)
        return node_id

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
        self.active_nodes = []
        self.collision_node_list = []
        self.collisions = 0
        self.group_done = None
        self.reserved_node = None
        self.rts_attempts = 0

    def add_node(self, node):
        self.nodes.append(node)

    def is_channel_busy(self, now):
        # Called while holding channel_lock.
        return self.channel_busy and now >= self.channel_visible_at

    def transmit(self, node, packet, rts=False):
        with self.channel_condition:
            now = time.perf_counter()

            if self.is_channel_busy(now):
                return "busy"

            if not self.channel_busy:
                self.channel_busy = True
                self.channel_visible_at = now + PROPAGATION_DELAY * TIME_SCALE
                self.group_done = threading.Event()
            else:
                # Channel occupied, but not yet visible to other nodes.
                if not self.collision_node_list:
                    self.collisions += 1
                    self.collision_node_list.extend(self.active_nodes)
                self.collision_node_list.append(node)

            if rts:
                self.rts_attempts += 1

            self.last_sensing_node = node
            self.active_nodes.append(node)
            done = self.group_done

        # Do not hold the channel lock during the transmission.
        frame_time = RTS_TIME if rts else TRANSMISSION_TIME
        time.sleep((frame_time + PROPAGATION_DELAY) * TIME_SCALE)

        with self.channel_condition:
            collided = node in self.collision_node_list
            if not collided and not rts:
                self.ap.receive_data(packet)

            self.active_nodes.remove(node)
            self.channel_condition.notify_all()

            # Only the last node that sensed idle may release the channel.
            # OS scheduling can cause nodes to finish out of order.
            if node is self.last_sensing_node:
                self.channel_condition.wait_for(lambda: not self.active_nodes)
                if rts and not collided:
                    # Keep the medium busy for CTS and the reserved data.
                    self.reserved_node = node
                else:
                    self.channel_busy = False
                    self.last_sensing_node = None
                self.collision_node_list.clear()
                done.set()

        # Each node learns its result after the whole group finishes.
        done.wait()
        if collided:
            return "collision"

        if rts:
            # No competing RTS succeeded, so the AP grants permission.
            cts_node_id = self.ap.send_cts(node.id)
            assert cts_node_id == node.id
            return "cts"

        return "success"

    def transmit_reserved_data(self, node, packet):
        # Only the node that received CTS may use the reserved channel.
        with self.channel_condition:
            assert self.reserved_node is node
            assert self.last_sensing_node is node
            assert self.channel_busy

        time.sleep((TRANSMISSION_TIME + PROPAGATION_DELAY) * TIME_SCALE)

        with self.channel_condition:
            self.ap.receive_data(packet)
            self.reserved_node = None
            self.channel_busy = False
            self.last_sensing_node = None
            self.channel_condition.notify_all()

        return "success"


def run_simulation(num_nodes, num_packets=20, use_rts_cts=False):
    ap = AccessPoint()
    network = Network(ap)

    nodes = [Node(id=i, network=network, rts_cts=use_rts_cts)
             for i in range(1, num_nodes + 1)]
    for node in nodes:
        network.add_node(node)

    
    threads = [threading.Thread(target=node.run) for node in nodes]
    for thread in threads:
        thread.start()

    # Generate one packet per node every 5 simulated milliseconds,
    # independently of the nodes' transmission and backoff loops.
    start_time = time.perf_counter()
    for i in range(num_packets):
        target = start_time + i * PACKET_INTERVAL * TIME_SCALE
        time.sleep(max(0, target - time.perf_counter()))
        generation_time = time.perf_counter()
        for node in nodes:
            node.create_packet(generation_time)

    # Include the full offered-load interval, including its idle tail.
    end_time = start_time + num_packets * PACKET_INTERVAL * TIME_SCALE
    time.sleep(max(0, end_time - time.perf_counter()))
    for node in nodes:
        node.finish_generation()
    for thread in threads:
        thread.join()

    duration = (time.perf_counter() - start_time) / TIME_SCALE
    throughput = ap.received_bytes * 8 / duration
    average_delay = (sum(ap.packet_delays) / len(ap.packet_delays)
                     if ap.packet_delays else 0)

    generated = sum(node.packets_generated for node in nodes)
    mode = "with RTS/CTS" if use_rts_cts else "without RTS/CTS"
    print(f"\nCSMA/CA {mode}, {num_nodes} node(s)")
    print(f"Packets generated: {generated}")
    print(f"Packets received: {ap.received_packets}")
    print(f"Simulation duration: {duration:.6f} s")
    print(f"Throughput: {throughput / 1e6:.3f} Mbps")
    print(f"Average packet delay: {average_delay * 1000:.3f} ms")
    print(f"Collisions: {network.collisions}")
    if use_rts_cts:
        print(f"RTS attempts: {network.rts_attempts}")
        print(f"CTS grants: {ap.cts_sent}")
        assert ap.cts_sent == ap.received_packets
        assert network.rts_attempts >= ap.cts_sent
    else:
        assert ap.cts_sent == 0 and network.rts_attempts == 0

    assert generated == ap.received_packets
    assert ap.received_bytes == generated * PACKET_SIZE
    assert not network.channel_busy and not network.active_nodes
    assert network.reserved_node is None
    assert network.last_sensing_node is None
    assert not network.collision_node_list
    assert all(not node.packet_queue for node in nodes)


if __name__ == "__main__":
    for num_nodes in (1, 5, 10):
        run_simulation(num_nodes, use_rts_cts=True)
