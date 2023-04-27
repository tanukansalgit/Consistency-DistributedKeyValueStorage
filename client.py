from initialiser import Initialiser
import socket
import time
import threading


def sendSetRequest(host, port, key, value, id):
    BUFFER_SIZE = 1024
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.connect((host, port))

    server.send(f"set {key} {value}".encode('utf8'))

    result = server.recv(BUFFER_SIZE)
    print('write result at client ', id ,': ', result.decode('utf8'))
    pass

def sendGetRequest(host, port, key, id):
    BUFFER_SIZE = 1024
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.connect((host, port))

    server.send(f"get {key}".encode('utf8'))

    result = server.recv(BUFFER_SIZE)

    server.close()
    print('get result at client ', id ,': ', result.decode('utf8'))
    pass

if __name__ == "__main__":
    BUFFER_SIZE = 1024

    library = Initialiser()
    servers = library.getReplicasInfo()['controlets']
    serverDetails = servers[1]

    time.sleep(2)

    threads = []

    threads.append( threading.Thread(target=(sendSetRequest), args=(servers[1]['host'], servers[1]['port'], 'tanu', 2, 2)))
    threads.append( threading.Thread(target=(sendSetRequest), args=(servers[2]['host'], servers[2]['port'], 'tanu', 3, 3)))
    threads.append( threading.Thread(target=(sendSetRequest), args=(servers[3]['host'], servers[3]['port'], 'tanu', 4, 4)))
    threads.append( threading.Thread(target=(sendSetRequest), args=(servers[2]['host'], servers[2]['port'], 'tanu', 5, 3)))
    threads.append( threading.Thread(target=(sendSetRequest), args=(servers[3]['host'], servers[3]['port'], 'tanu', 9, 4)))
    threads.append( threading.Thread(target=(sendSetRequest), args=(servers[2]['host'], servers[2]['port'], 'tanu', 8, 3)))
    threads.append( threading.Thread(target=(sendSetRequest), args=(servers[3]['host'], servers[3]['port'], 'tanu', 7, 4)))

    for t in threads:
        t.start()

    for t in threads:
        t.join()

    threads = []

    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[1]['host'], servers[1]['port'], 'tanu', 1)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[2]['host'], servers[2]['port'], 'tanu', 2)))

    for t in threads:
        t.start()

    for t in threads:
        t.join()

    time.sleep(2)

    threads = []

    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[1]['host'], servers[1]['port'], 'tanu', 1)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[2]['host'], servers[2]['port'], 'tanu', 2)))

    for t in threads:
        t.start()

    for t in threads:
        t.join()

    time.sleep(5)
    threads = []
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[1]['host'], servers[1]['port'], 'tanu', 2)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[2]['host'], servers[2]['port'], 'tanu', 3)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[3]['host'], servers[3]['port'], 'tanu', 4)))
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
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[1]['host'], servers[1]['port'], 'tanu', 2)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[2]['host'], servers[2]['port'], 'tanu', 3)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[3]['host'], servers[3]['port'], 'tanu', 4)))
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
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[1]['host'], servers[1]['port'], 'tanu', 2)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[2]['host'], servers[2]['port'], 'tanu', 3)))
    threads.append( threading.Thread(target=(sendGetRequest), args=(servers[3]['host'], servers[3]['port'], 'tanu', 4)))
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








