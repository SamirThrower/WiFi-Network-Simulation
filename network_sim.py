import time
import threading
import random

DATA_RATE = 54_000_000          # bits per second
PACKET_SIZE = 1024              # bytes
PACKET_INTERVAL = 0.005         # seconds
TRANSMISSION_TIME = PACKET_SIZE * 8 / DATA_RATE
PROPAGATION_DELAY = 3e-6         # seconds
RTS_SIZE = 20                   # bytes
RTS_TIME = RTS_SIZE * 8 / DATA_RATE


class Node:
    def __init__(self, id, network):
        self.id = id
        self.network = network
        self.backoff_counter = 0
        self.packet_queue = []
        self.packets_generated = 0

    def create_packet(self):
        self.packets_generated += 1

        packet = {
            "packet_id": self.packets_generated,
            "node_id": self.id,
            "size": PACKET_SIZE,
            "generation_time": time.perf_counter()
        }

        self.packet_queue.append(packet)

        print(f"Node {self.id} generated packet {packet['packet_id']}")

    def send_data(self):
        if len(self.packet_queue) > 0:
            packet = self.packet_queue[0]

            print(f"Node {self.id} attempting transmission")

            self.network.transmit(packet)

            self.packet_queue.pop(0)

    def run(self, num_packets):
        for i in range(num_packets):
            start_time = time.perf_counter()

            self.create_packet()
            self.send_data()

            elapsed_time = time.perf_counter() - start_time

            if i < num_packets - 1:
                time.sleep(max(0, PACKET_INTERVAL - elapsed_time))


class AccessPoint:
    def __init__(self):
        self.received_packets = 0
        self.received_bytes = 0

    def receive_data(self, packet):
        self.received_packets += 1
        self.received_bytes += packet["size"]

        print(f"AP received packet {packet['packet_id']} "
              f"from Node {packet['node_id']}")


class Network:
    def __init__(self, ap):
        self.ap = ap
        self.nodes = []
        self.channel_busy = False
        self.channel_lock = threading.Lock()

    def add_node(self, node):
        self.nodes.append(node)

    def transmit(self, packet):
        with self.channel_lock:
            self.channel_busy = True

            print(f"Node {packet['node_id']} transmitting data...")

            time.sleep(TRANSMISSION_TIME)
            time.sleep(PROPAGATION_DELAY)

            self.ap.receive_data(packet)

            self.channel_busy = False


def run_simulation(num_nodes, num_packets):
    ap = AccessPoint()
    network = Network(ap)

    nodes = [Node(id=i, network=network)
             for i in range(1, num_nodes + 1)]

    for node in nodes:
        network.add_node(node)

    threads = [threading.Thread(target=node.run, args=(num_packets,))
               for node in nodes]

    for thread in threads:
        thread.start()

    for thread in threads:
        thread.join()

    print("\nSimulation complete")
    print(f"Total packets generated: {sum(node.packets_generated for node in nodes)}")
    print(f"Total packets received: {ap.received_packets}")
    print(f"Total bytes received: {ap.received_bytes}")


if __name__ == "__main__":
    print("Running basic network simulation")
    run_simulation(num_nodes=5, num_packets=10)