import time
import threading
import random

DATA_RATE = 54_000_000          # bits per second
PACKET_SIZE = 1024              # bytes
PACKET_INTERVAL = 0.005         # seconds
TRANSMISSION_TIME = PACKET_SIZE * 8 / DATA_RATE
PROPAGATION_DELAY = 3e-6        # seconds
RTS_SIZE = 20                   # bytes
RTS_TIME = RTS_SIZE * 8 / DATA_RATE


class Node:
    def __init__(self, id, network):
        self.id = id
        self.network = network
        self.backoff_counter = 0
        self.packet_queue = []
        self.packets_generated = 0
        self.packets_sent = 0

    def create_packet(self):
        self.packets_generated += 1

        packet = {
            "id": self.packets_generated,
            "source": self.id,
            "size": PACKET_SIZE,
            "generation_time": time.perf_counter()
        }

        self.packet_queue.append(packet)

        print(f"Node {self.id} created packet {packet['id']}")

    def send_data(self):
        if len(self.packet_queue) == 0:
            return

        packet = self.packet_queue[0]

        print(f"Node {self.id} attempting to send packet {packet['id']}")

        if self.network.transmit(packet):
            self.packet_queue.pop(0)
            self.packets_sent += 1

    def run(self, num_packets):
        next_generation = time.perf_counter()

        for i in range(num_packets):
            time.sleep(max(0, next_generation - time.perf_counter()))

            self.create_packet()
            self.send_data()

            next_generation += PACKET_INTERVAL


class AccessPoint:
    def __init__(self):
        self.received_packets = 0
        self.received_bytes = 0

    def receive_data(self, packet):
        self.received_packets += 1
        self.received_bytes += packet["size"]

        print(f"AP received packet {packet['id']} "
              f"from Node {packet['source']}")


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

            print(f"Node {packet['source']} transmitting "
                  f"packet {packet['id']}")

            time.sleep(TRANSMISSION_TIME)
            time.sleep(PROPAGATION_DELAY)

            self.ap.receive_data(packet)

            self.channel_busy = False

        return True


def run_simulation(num_nodes, packets_per_node):
    ap = AccessPoint()
    network = Network(ap)

    threads = []

    for i in range(num_nodes):
        node = Node(i + 1, network)
        network.add_node(node)

    for node in network.nodes:
        thread = threading.Thread(
            target=node.run,
            args=(packets_per_node,)
        )

        threads.append(thread)

    for thread in threads:
        thread.start()

    for thread in threads:
        thread.join()

    print("\nSimulation complete")
    print(f"Number of nodes: {num_nodes}")
    print(f"Packets generated: "
          f"{sum(node.packets_generated for node in network.nodes)}")
    print(f"Packets received: {ap.received_packets}")
    print(f"Bytes received: {ap.received_bytes}")


if __name__ == "__main__":
    run_simulation(num_nodes=3, packets_per_node=5)
