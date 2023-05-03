from multiprocessing import Process
import socket
import threading
import hashlib
import random
import time

COUNTER_LOCK = threading.Lock()
QUEUE_LOCK = threading.Lock()
LOG_FILE_LOCK = threading.Lock()

SEQUENTIAL_CONSISTENCY = 'sequential'
LINEAR_CONSISTENCY = 'linear'
EVENTUAL_CONSISTENCY = 'eventual'

class Controlet(Process):
    def __init__(self, id, consistency, host, port, controletsInfo, dataletsInfo, nControlets):
        super(Controlet, self).__init__()
        self.nReplicas = nControlets
        self.id = id
        self.consistency = consistency
        self.host = host
        self.port = port
        self.controletsInfo = controletsInfo
        self.dataletsInfo = dataletsInfo

        self.encoding = 'utf8'
        self.bufferSize = 4096
        self.counter = 0

        self.queue = []
        self.tobAcksRecieved = {}
        self.readyMessagesRecieved = set()
        self.broadcastedRequestsSent = set()
        self.acksSent = set()
        self.connectionMapping = {}

        self.requestType = { 'get' : 'GET' , 'set' : 'SET', 'ack' : 'ACKNOWLEDGE', 'ready' : 'READY'}
        self.logFile = f"{self.consistency}-log-{self.id}.txt"

        pass

    def __getLocalAcknowledgementRequest(self, id, uniqueId):
        return f"local 0 {id} {self.requestType['ack']} 0 {uniqueId}"

    def __getLocalReadyRequest(self, id, uniqueId):
        return f"local 0 {id} {self.requestType['ready']} 0 {uniqueId}"

    def __getLocalReadWriteRequest(self, counter, id, requestType, uniqueId, key, value, flag, length):
        return f"local {counter} {id} {requestType} {uniqueId} {key} {value} {flag} {length}"

    def __getMappedServer(self, key):
        hashKey = key.encode("utf8")
        h = hashlib.sha256(hashKey)
        return (int(h.hexdigest(), base=16) % self.nReplicas)

    def __getRequestForDatalet(self, key):
        return self.__encode(f"get {key}")

    def __getUniqueNumnber(self):
        min = pow(10, 5-1)
        max = pow(10, 5) - 1
        return str(random.randint(min, max))

    def __setRequestForDatalet(self, key, value, flag, length, counter):
        return self.__encode(f"set {key} {value} {flag} {length} {counter}")

    def __putRequestsInQueue(self, counter, id, requestType, uniqueNumber, key, value, flag=0, length=0):
        QUEUE_LOCK.acquire()
        self.queue.append((counter, id, requestType, uniqueNumber, key, value, flag, length ))
        self.queue.sort(key=lambda x:(x[0], x[1]))
        QUEUE_LOCK.release()
         #if havent set broadcast message yet, send broadcast message to all other controlets and add to boradcastRequestsSent
        if id == self.id:
            controletRequest = self.__getLocalReadWriteRequest(counter, id, requestType, uniqueNumber, key, value, flag, length)
            for index in self.controletsInfo:
                if index != self.id:
                    threading.Thread(target=(self.__sendRequestsToControlet), args=(index, controletRequest,)).start()
            self.broadcastedRequestsSent.add(uniqueNumber)

    def __encode(self, request):
        return request.encode(self.encoding)

    def __recieveData(self, connection):
        data = b''
        while(1):
            chunk = connection.recv(self.bufferSize)
            data = data+ chunk
            if len(chunk) < self.bufferSize:
                break
        return data.decode(self.encoding)

    def __sendRequestsToDatalet(self, id , request):
        try:
            datalet = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            datalet.connect((self.dataletsInfo[id]['host'], self.dataletsInfo[id]['port']))

            datalet.send(request)

            response = datalet.recv(self.bufferSize)
            # datalet.close()
            return response

        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for Send-Request-To-Datalet : {e}")

    def __sendRequestsToControlet(self, id ,request):
        try:
            controlet = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            controlet.connect((self.controletsInfo[id]['host'], self.controletsInfo[id]['port']))

            controlet.send(("".join(request)).encode(self.encoding))

            response = controlet.recv(self.bufferSize)

            controlet.close()
            return response
        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for Send-Request-To-Controlet : {e}")
        pass

    def __read(self, connection, key):
        try:
            if self.consistency == EVENTUAL_CONSISTENCY or self.consistency == SEQUENTIAL_CONSISTENCY:
                response = self.__sendRequestsToDatalet(self.id , self.__getRequestForDatalet(key))
                response = response.decode(self.encoding).split(" - ")
                for res in response:
                    connection.send(res.encode(self.encoding))
                connection.close()
            elif self.consistency == LINEAR_CONSISTENCY:
                self.__increment_counter()
                uniqueNumber = self.__getUniqueNumnber()
                self.tobAcksRecieved[uniqueNumber] = [0, set()]
                self.__putRequestsInQueue(self.counter, self.id, self.requestType['get'], uniqueNumber, key, 0, 0, 0)
                self.connectionMapping[uniqueNumber] = connection

        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for Read : {e}")


    def __increment_counter(self):
        COUNTER_LOCK.acquire()

        self.counter += 1

        COUNTER_LOCK.release()

    def __write(self, connection, message):
        try:
            request = message.split("\r\n")
            keyString = request[0].split(" ")
            valueString = "".join(request[1:])

            key, value, flag, length = keyString[1], valueString, keyString[2], keyString[4]

            def eventual( key, value ):
                #get Mapped Server for the Object
                mappedId = self.__getMappedServer(key)
                # If current server is the mapped server, send requests to all the datalets to update their local-kvStore
                if mappedId == self.id :
                    self.__increment_counter()
                    dataletRequest = self.__setRequestForDatalet(key, value, flag, length, self.counter)

                    #Send its local-datalet update immediately, and send the response
                    response = self.__sendRequestsToDatalet(self.id , dataletRequest )
                    connection.send(response)

                    #time to sleep, to show stale requests
                    time.sleep(5)

                    #Sending set requests to all other datalets
                    for index in self.dataletsInfo:
                        if index != self.id:
                            threading.Thread(target=(self.__sendRequestsToDatalet), args=(index, dataletRequest)).start()
                #Else, Forward the request to the mapped server for the object
                else:
                    response = self.__sendRequestsToControlet( mappedId, message )
                    connection.send(response)

            def tob(key, value):
                self.__increment_counter()
                uniqueNumber = self.__getUniqueNumnber()
                self.tobAcksRecieved[uniqueNumber] = [0, set()]
                self.__putRequestsInQueue(self.counter, self.id, self.requestType['set'], uniqueNumber, key, value, flag, length)
                self.connectionMapping[uniqueNumber] = connection
            if self.consistency == EVENTUAL_CONSISTENCY:
                eventual(key, value)

            if self.consistency == SEQUENTIAL_CONSISTENCY or self.consistency == LINEAR_CONSISTENCY:
                tob(key, value)

        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for Write : {e}")

    def __tobReadWrite(self, request):
        try:
            message = request.split(' ')
            counter, id, requestType, uniqueId, key, value, flag, length =  int(message[1]), int(message[2]), message[3], message[4], message[5], message[6], message[7], message[8]
            self.__putRequestsInQueue(counter, id, requestType, uniqueId, key, value, flag, length)
        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for handle-tob-read-write : {e}")

    def __tobReady(self, request):
        try:
            message = request.split(' ')
            uniqueId = message[5]
            self.readyMessagesRecieved.add(uniqueId)
        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for handle-tob-ready : {e}")

    def __tobAcknowledgement(self, request):
        message = request.split(' ')
        id, uniqueId = int(message[2]), message[5]

        previousAcks = self.tobAcksRecieved[uniqueId]
        if id not in previousAcks[1]:
            self.tobAcksRecieved[uniqueId][0] = self.tobAcksRecieved[uniqueId][0] + 1
            self.tobAcksRecieved[uniqueId][1].add(id)

    def __performTobReadOperation(self, key, uniqueId=None):
        request = self.__getRequestForDatalet(key)
        response = self.__sendRequestsToDatalet(self.id, request)
        if uniqueId is not None:
            connection = self.connectionMapping[uniqueId]
            response = response.decode(self.encoding).split(" - ")
            for res in response:
                connection.send(res.encode(self.encoding))
            connection.close()

    def __performTobWriteOperation(self, key, value, flag, length, uniqueId=None):
        dataletRequest = self.__setRequestForDatalet(key, value, flag, length, self.counter)
        response = self.__sendRequestsToDatalet(self.id , dataletRequest )
        if uniqueId is not None:
            connection = self.connectionMapping[uniqueId]
            connection.send(response)
            connection.close()

    def __writeToLogFile(self, operation, key, value=None):
        LOG_FILE_LOCK.acquire()
        file = open(self.logFile, 'a')
        file.write(f"{operation} {key} {value} \n")
        file.close()
        LOG_FILE_LOCK.release()

    def __totalOrderBroadcast(self):
        try:
            while(1):
                if self.queue:
                    QUEUE_LOCK.acquire()

                    self.queue.sort(key=lambda x:(x[0], x[1]))
                    counter, id, requestType, uniqueNumber, key, value, flag, length = self.queue[0]
                    if id == self.id:
                        # If acks from all other controlets recieved
                        if self.tobAcksRecieved[uniqueNumber][0] == self.nReplicas - 1:
                            #send ready message to all the controlets
                            controletRequest = self.__getLocalReadyRequest(id, uniqueNumber)
                            for index in self.controletsInfo:
                                if index != self.id:
                                    threading.Thread(target=(self.__sendRequestsToControlet), args=(index, controletRequest)).start()

                            #Perform operation, and the queue is locked
                            if requestType == self.requestType['get']:
                                self.__performTobReadOperation(key, uniqueNumber)
                            elif requestType == self.requestType['set']:
                                self.__performTobWriteOperation(key, value, flag, length, uniqueNumber)

                            poppedElement = self.queue.pop(0)
                            self.__writeToLogFile(poppedElement[2], poppedElement[4], poppedElement[5])
                    else:
                        # If ready message is recieved
                        if uniqueNumber in self.readyMessagesRecieved:
                            #Perform operation, and the queue is locked
                            if requestType == self.requestType['set']:
                                self.__performTobWriteOperation(key, value, flag, length, None)

                            poppedElement = self.queue.pop(0)
                            self.__writeToLogFile(poppedElement[2], poppedElement[4], poppedElement[5])
                        # Send acknowledgement for the message
                        elif uniqueNumber not in self.acksSent:
                            controletRequest = self.__getLocalAcknowledgementRequest(self.id, uniqueNumber)
                            self.acksSent.add(uniqueNumber)
                            threading.Thread(target=(self.__sendRequestsToControlet), args=(id, controletRequest)).start()

                    QUEUE_LOCK.release()

        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for Write : {e}")

    def __handleRead(self, connection, request):
        request = request.split("\r\n")
        keyString = request[0].split(" ")
        key = keyString[1]
        threading.Thread(target=(self.__read), args=(connection, key,)).start()


    def __handleWrite(self, connection, request):
        threading.Thread(target=(self.__write), args=(connection, request)).start()

    def __handleTob(self, request):
        message = request.split(" ")
        requestType = message[3]
        if requestType == self.requestType['set'] or requestType == self.requestType['get']:
            threading.Thread(target=(self.__tobReadWrite), args=(request,)).start()
        elif requestType == self.requestType['ready']:
            threading.Thread(target=(self.__tobReady), args=(request,)).start()
        elif requestType == self.requestType['ack']:
            threading.Thread(target=(self.__tobAcknowledgement), args=(request,)).start()

    def run(self):
        try:
            print(f'[Controlet Info] at Node {self.id} : running at port {self.port}')

            if( self.consistency == SEQUENTIAL_CONSISTENCY or self.consistency == LINEAR_CONSISTENCY):
                threading.Thread(target=(self.__totalOrderBroadcast), args=()).start()
                file= open(self.logFile,"w+")
                file.close()

            server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            server.bind((self.host, self.port))

            server.listen()

            while True:
                try:
                    connection, address = server.accept()
                    dataBytes = self.__recieveData(connection)

                    if dataBytes[:3] == 'get':
                        self.__handleRead(connection, dataBytes)
                    elif dataBytes[:3] == 'set':
                        self.__handleWrite(connection, dataBytes)
                    elif dataBytes[:5]== 'local':
                        self.__handleTob(dataBytes, )
                        connection.close()
                    else:
                        connection.send(b"Invalid request\r\n")
                except Exception as e:
                    print(f"Error at Sequencer server {self.id} __startTcpConnection : ", e)
        except Exception as e:
             print(f"[Controlet Exception] at Node {self.id} for server-running : {e}")





