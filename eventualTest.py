from initialiser import Initialiser
import time
import threading
import random
import string
import configparser
from pymemcache.client.base import Client


def sendSetRequest(host, port, key, value, id):
    client = Client(host + ":" + str(port), default_noreply=False)
    result = client.set(key, value)
    print('write result at client ', id ,': ', result)
    pass

def sendGetRequest(host, port, key, id):
    client = Client(host + ":" + str(port))
    result = client.get(key)
    print('get result at client ', id ,': ', result)
    pass

def generateRandomString():
    length = 7
    letters = string.ascii_lowercase
    result = ''.join(random.choice(letters) for i in range(length))
    return result

if __name__ == "__main__":

    config = configparser.ConfigParser()
    config.read('.env')

    numberOfReplicas = int(config['EVENTUAL']['NUMBER_OF_REPLICAS'])
    consistency = config['EVENTUAL']['CONSISTENCY']

    library = Initialiser(consistency, numberOfReplicas)
    servers = library.getReplicasInfo()['controlets']

    # ================================================ TEST1 START(SPREADING SET ACROSS ALL REPLICAS) ======================================================================

    # Set key, value to one replica
    print("============= TEST1 : Single Write Operation===============")
    index = random.randint(0,numberOfReplicas-1)
    key = generateRandomString()
    value = generateRandomString()
    threads = []
    threads.append( threading.Thread(target=(sendSetRequest), args=(servers[index]['host'], servers[index]['port'], key, value, index)))

    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Read same key from all replica, which shows eventual consistency
    time.sleep(7)

    print("=============== TEST1: Reading same Operation from all the replicas ===============")
    threads = []
    for index in range(numberOfReplicas):
        threads.append( threading.Thread(target=(sendGetRequest), args=(servers[index]['host'], servers[index]['port'], key, index)))

    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # ================================================ TEST1 END ======================================================================


    time.sleep(2)

    # ================================================ TEST2 START (STALE REQUESTS)======================================================================
    print("============= TEST2 : SET REQUEST for same key in multiple Replicas===============")

    threads = []
    for i in range(10):
        index = random.randint(0, numberOfReplicas-1)
        value = generateRandomString()
        threads.append( threading.Thread(target=(sendSetRequest), args=(servers[index]['host'], servers[index]['port'], key, value, index)))

    for t in threads:
        t.start()
    for t in threads:
        t.join()

    print("============= TEST2 : GET REQUEST for same key on all Replicas immediately===============")

    threads = []
    for index in range(numberOfReplicas):
        threads.append( threading.Thread(target=(sendGetRequest), args=(servers[index]['host'], servers[index]['port'], key, index)))

    for t in threads:
        t.start()
    for t in threads:
        t.join()

    time.sleep(7)
    print("============= TEST2 : GET REQUEST for same key on all Replicas after some time===============")

    threads = []
    for index in range(numberOfReplicas):
        threads.append( threading.Thread(target=(sendGetRequest), args=(servers[index]['host'], servers[index]['port'], key, index)))

    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # ================================================ TEST2 END ======================================================================




