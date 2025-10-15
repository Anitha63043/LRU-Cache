import threading
import time
import random
from collections import defaultdict

metrics = {
    'get_requests': 0,
    'put_requests': 0,
    'cache_hits': 0,
    'cache_misses': 0,
    'latencies': [],
    'node_hits': defaultdict(int),
    'node_misses': defaultdict(int),
    'node_evictions': defaultdict(int),
}

metrics_lock = threading.Lock()
class Node:
    def __init__(self, key, value):
        self.key = key
        self.value = value
        self.prev = None
        self.next = None
class LRUCache:
    def __init__(self, capacity, node_id):
        self.capacity = capacity
        self.node_id = node_id
        self.lock = threading.Lock()
        self.cache = {}
        self.head = Node(0, 0)
        self.tail = Node(0, 0)
        self.head.next = self.tail
        self.tail.prev = self.head
        self.eviction_count = 0
    def _remove(self, node):
        """Remove an existing node from the linked list."""
        prev_node = node.prev
        next_node = node.next
        prev_node.next = next_node
        next_node.prev = prev_node

    def _add_to_front(self, node):
        """Add node right after head."""
        node.next = self.head.next
        node.prev = self.head
        self.head.next.prev = node
        self.head.next = node
    def get(self, key):
        with self.lock:
            if key not in self.cache:
                return -1
            node = self.cache[key]
            self._remove(node)
            self._add_to_front(node)
            return node.value

    def put(self, key, value):
        with self.lock:
            if key in self.cache:
                node = self.cache[key]
                node.value = value
                self._remove(node)
                self._add_to_front(node)
            else:
                if len(self.cache) >= self.capacity:
                    lru = self.tail.prev
                    self._remove(lru)
                    del self.cache[lru.key]
                    self.eviction_count += 1
                new_node = Node(key, value)
                self.cache[key] = new_node
                self._add_to_front(new_node)
                
import hashlib
import bisect

class ConsistentHashRing:
    def __init__(self, nodes=None, replicas=100):
        """
        nodes: list of node identifiers (strings)
        replicas: number of virtual nodes per physical node
        """
        self.replicas = replicas
        self.ring = []
        self._nodes = dict()  # hash -> node_id
        if nodes:
            for node in nodes:
                self.add_node(node)   
    def _hash(self, key):
        """Return a hash value using md5, as integer."""
        key_bytes = key.encode('utf-8')
        m = hashlib.md5()
        m.update(key_bytes)
        return int(m.hexdigest(), 16)

    def add_node(self, node):
        """Add a node and its replicas to the ring."""
        for i in range(self.replicas):
            virtual_node_key = f"{node}#{i}"
            h = self._hash(virtual_node_key)
            bisect.insort(self.ring, h)
            self._nodes[h] = node

    def remove_node(self, node):
        """Remove node and its replicas from the ring."""
        for i in range(self.replicas):
            virtual_node_key = f"{node}#{i}"
            h = self._hash(virtual_node_key)
            index = bisect.bisect_left(self.ring, h)
            if index < len(self.ring) and self.ring[index] == h:
                self.ring.pop(index)
                del self._nodes[h]

    def get_node(self, key):
        """Get the closest node for the given key."""
        if not self.ring:
            return None
        h = self._hash(key)
        # Find the first node hash >= h, or wrap around to first node
        index = bisect.bisect(self.ring, h)
        if index == len(self.ring):
            index = 0
        return self._nodes[self.ring[index]]
          
class DistributedLRUCache:
    def __init__(self, node_ids, capacity_per_node=100):
        self.nodes = {
            node_id: LRUCache(capacity_per_node, node_id)
            for node_id in node_ids
        }
        self.hash_ring = ConsistentHashRing(node_ids)

    def get(self, key):
        node_id = self.hash_ring.get_node(key)
        value = self.nodes[node_id].get(key)
        return value, node_id

    def put(self, key, value):
        node_id = self.hash_ring.get_node(key)
        self.nodes[node_id].put(key, value)
        return node_id
    
    
def client_simulation(cache_cluster, thread_id, operations=100):
    for _ in range(operations):
        op = random.choice(['get', 'put'])
        key = f"key{random.randint(1, 50)}"
        start_time = time.time()

        if op == 'put':
            value = f"value{random.randint(1, 1000)}"
            node_id = cache_cluster.put(key, value)

            with metrics_lock:
                metrics['put_requests'] += 1

            print(f"[Thread-{thread_id}] PUT {key} = {value} → {node_id}")

        else:
            value, node_id = cache_cluster.get(key)

            with metrics_lock:
                metrics['get_requests'] += 1
                if value == -1:
                    metrics['cache_misses'] += 1
                    metrics['node_misses'][node_id] += 1
                else:
                    metrics['cache_hits'] += 1
                    metrics['node_hits'][node_id] += 1

            print(f"[Thread-{thread_id}] GET {key} = {value} → {node_id}")

        latency = time.time() - start_time
        with metrics_lock:
            metrics['latencies'].append(latency)

        time.sleep(random.uniform(0.01, 0.05))
def print_metrics(cache_cluster):
    print("\n--- Performance Metrics Report ---")
    total_ops = metrics['get_requests'] + metrics['put_requests']
    avg_latency = sum(metrics['latencies']) / len(metrics['latencies']) if metrics['latencies'] else 0

    print(f"Total operations: {total_ops}")
    print(f"PUT requests: {metrics['put_requests']}")
    print(f"GET requests: {metrics['get_requests']}")
    print(f"Cache hits: {metrics['cache_hits']}")
    print(f"Cache misses: {metrics['cache_misses']}")
    print(f"Hit rate: {metrics['cache_hits'] / metrics['get_requests']:.2%}")
    print(f"Average latency: {avg_latency * 1000:.2f} ms")

    print("\n--- Per Node Stats ---")
    for node_id, node in cache_cluster.nodes.items():
        evictions = node.eviction_count
        hits = metrics['node_hits'].get(node_id, 0)
        misses = metrics['node_misses'].get(node_id, 0)
        print(f"{node_id}: hits={hits}, misses={misses}, evictions={evictions}")
if __name__ == "__main__":
    node_ids = ['node1', 'node2', 'node3']
    distributed_cache = DistributedLRUCache(node_ids, capacity_per_node=10)

    threads = []
    for i in range(5):  # 5 client threads
        t = threading.Thread(target=client_simulation, args=(distributed_cache, i))
        t.start()
        threads.append(t)

    for t in threads:
        t.join()

    print_metrics(distributed_cache)
