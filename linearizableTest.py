from initialiser import Initialiser
import time
import threading
from pymemcache.client.base import Client
import random


def sendSetRequest(host, port, key, value, id):
    BUFFER_SIZE = 1024
    client = Client(host + ":" + str(port), default_noreply=False)
    result = client.set(key, value)
    print('write result at client ', id ,': ', result)
    pass

def sendGetRequest(host, port, key, id):
    try:
        client = Client(host + ":" + str(port))
        result = client.get(key)
        print('get result at client ', id ,': ', result)
    except Exception as e:
        print(f"Esception in trest with id {id} = {e} ")
    pass

if __name__ == "__main__":
    BUFFER_SIZE = 1024
    numberOfReplicas = 10

    library = Initialiser('linearizable', numberOfReplicas)
    servers = library.getReplicasInfo()['controlets']
    serverDetails = servers[1]

    threads = []
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[1]['host'], servers[1]['port'], 'alpha', 2)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[2]['host'], servers[2]['port'], 'abc', 3)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[3]['host'], servers[3]['port'], 'alpha', 4)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[4]['host'], servers[4]['port'], 'tanu', 5)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[5]['host'], servers[5]['port'], 'tanu', 6)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[6]['host'], servers[6]['port'], 'tanu', 7)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[7]['host'], servers[7]['port'], 'tanu', 8)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[8]['host'], servers[8]['port'], 'tanu', 9)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[9]['host'], servers[9]['port'], 'tanu', 10)))


    for t in threads:
        t.start()

    for t in threads:
        t.join()

    time.sleep(5)

    threads = []
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[1]['host'], servers[1]['port'], 'alpha', 2)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[2]['host'], servers[2]['port'], 'abc', 3)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[3]['host'], servers[3]['port'], 'alpha', 4)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[4]['host'], servers[4]['port'], 'tanu', 5)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[5]['host'], servers[5]['port'], 'tanu', 6)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[6]['host'], servers[6]['port'], 'tanu', 7)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[7]['host'], servers[7]['port'], 'tanu', 8)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[8]['host'], servers[8]['port'], 'tanu', 9)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[9]['host'], servers[9]['port'], 'tanu', 10)))


    for t in threads:
        t.start()

    for t in threads:
        t.join()








