import threading
import string
import random
import time
import socket
from pymemcache.client.base import Client
from initialiser import Initialiser
import time
import matplotlib.pyplot as plt

def random_string(length):
    letters = string.ascii_lowercase
    result_str = ''.join(random.choice(letters) for i in range(length))
    return result_str


def customClient(address, message):
    clientSocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    clientSocket.connect(address)

    clientSocket.sendall(message)
    # response = clientSocket.recv(PAYLOAD_SIZE)
    # print("Response for set key", response)
    clientSocket.close()


def memcacheClientSet(address, key, value, response_times, index):
    start_time = time.time()
    c = Client(address)
    response = c.set(key, value, noreply=False)
    print("SET response ", response)
    end_time = time.time()
    c.close()
    response_times[index] = end_time - start_time


def memcacheClientGet(address, key, response_times, index):
    start_time = time.time()
    c = Client(address)
    response = c.get(key)
    print("GET response ", response)
    end_time = time.time()
    c.close()
    response_times[index] = end_time - start_time


if __name__ == "__main__":
    PAYLOAD_SIZE = 4096
    numberOfReplicas = 10

    kvs = Initialiser('linearizable', numberOfReplicas)

    server_addresses = kvs.getReplicasInfo()['controlets']

    server_addresses = [ (server_addresses[i]['host'], server_addresses[i]['port']) for i in server_addresses]

    set_avg_response_times = []
    get_avg_response_times = []
    set_and_get_avg_response_times = []

    for num in ([10,30,50,70,100]):
        numRequests = num
        keys_generated = [random_string(7) for i in range(numRequests)]

        # SET TEST CASE
        response_times = [float("inf") for _ in range(numRequests)]
        threads = []
        for i in range(numRequests):
            setKey = keys_generated[i]
            setValue = random_string(7)
            t = threading.Thread(target=(memcacheClientSet), args=(
                random.choice(server_addresses), setKey, setValue, response_times, i))
            threads.append(t)

        random.shuffle(threads)

        for t in threads:
            t.start()

        for t in threads:
            t.join()

        avg_response_time = sum(response_times) / num
        set_avg_response_times.append(avg_response_time)
        print("SET TEST CASE COMPLETED")

        # GET TEST CASE
        response_times = [float("inf") for _ in range(numRequests)]
        threads = []
        for i in range(numRequests):
            getKey = keys_generated[i]
            t = threading.Thread(target=(memcacheClientGet), args=(
                random.choice(server_addresses), getKey, response_times, i))
            threads.append(t)

        random.shuffle(threads)

        for t in threads:
            t.start()

        for t in threads:
            t.join()

        avg_response_time = sum(response_times) / num
        get_avg_response_times.append(avg_response_time)

        # SET AND GET TEST CASE
        response_times = [float("inf") for _ in range(numRequests)]
        threads = []
        for i in range(numRequests):
            if i % 2 == 0:
                getKey = random.choice(keys_generated)
                t = threading.Thread(target=(memcacheClientGet), args=(
                    random.choice(server_addresses), getKey, response_times, i))
                threads.append(t)
            else:
                setKey = keys_generated[i]
                setValue = random_string(7)
                t = threading.Thread(target=(memcacheClientSet), args=(
                    random.choice(server_addresses), setKey, setValue, response_times, i))
                threads.append(t)

        random.shuffle(threads)

        for t in threads:
            t.start()

        for t in threads:
            t.join()

        avg_response_time = sum(response_times) / num
        set_and_get_avg_response_times.append(avg_response_time)

        print(f"test completed {num}")

    print(set_avg_response_times)
    print(get_avg_response_times)
    print(set_and_get_avg_response_times)

    exit()