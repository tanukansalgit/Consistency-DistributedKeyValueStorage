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
    print('write result at client ', id , ' for key ', key, ' and value ', value , ' : ' , result)
    pass

def sendGetRequest(host, port, key, id):
    client = Client(host + ":" + str(port))
    result = client.get(key)
    print('get result at client ', id ,' for key ', key, ' : ', result)
    pass

def generateRandomString():
    length = 7
    letters = string.ascii_lowercase
    result = ''.join(random.choice(letters) for i in range(length))
    return result

if __name__ == "__main__":
    config = configparser.ConfigParser()
    config.read('.env')

    numberOfReplicas = int(config['SEQUENTIAL']['NUMBER_OF_REPLICAS'])
    consistency = config['SEQUENTIAL']['CONSISTENCY']

    library = Initialiser(consistency, numberOfReplicas)
    servers = library.getReplicasInfo()['controlets']

    # ================================================ TEST1 START ======================================================================

    print("============= TEST 1 : MULTIPLE WRITE OPERATIONS ON DIFFERENT REPLICAS===============")

    availableKeys = []
    threads = []

    for i in range(5):
        index = random.randint(0,numberOfReplicas-1)
        key = generateRandomString()
        value = generateRandomString()

        availableKeys.append(key)
        threads.append( threading.Thread(target=(sendSetRequest), args=(servers[index]['host'], servers[index]['port'], key, value, index)))

    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # ================================================ TEST1 END ======================================================================


    # ================================================ TEST2 START======================================================================
    time.sleep(7)

    print("=============== TEST 2: MULTIPLE READ OPERATIONS ON DIFFERENT REPLICAS ===============")

    threads = []
    for i in range(5):
        key = random.choice(availableKeys)
        index = random.randint(0,numberOfReplicas-1)
        threads.append( threading.Thread(target=(sendGetRequest), args=(servers[index]['host'], servers[index]['port'], key, index)))

    for t in threads:
        t.start()
    for t in threads:
        t.join()


    time.sleep(2)

    # ================================================ TEST2 END ======================================================================




