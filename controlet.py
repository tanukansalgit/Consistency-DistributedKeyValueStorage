from multiprocessing import Process
import socket
import threading
import hashlib
import heapq
import random

class Controlet(Process):
    def __init__(self, id, consistency, host, port, controletsInfo, dataletsInfo, nControlets):
        super(Controlet, self).__init__()
        self.nReplicas = 10
        self.id = id
        self.consistency = consistency
        self.host = host
        self.port = port
        self.controletsInfo = controletsInfo
        self.dataletsInfo = dataletsInfo
        self.nControlets = nControlets

        self.encoding = 'utf8'
        self.bufferSize = 1024
        self.counter = 0

        self.queue = []
        self.tobAcksRecieved = {}
        self.readyMessagesRecieved = set()
        self.broadcastedRequestsSent = set()
        self.acksSent = set()

        self.requestType = { 'get' : 'GET' , 'set' : 'SET', 'ack' : 'ACKNOWLEDGE', 'ready' : 'READY'}

        pass


    def __getLocalAcknowledgementRequest(self, id, uniqueId):
        return self.__encode(f"local 0 {id} {self.requestType['ack']} 0 {uniqueId}")

    def __getLocalReadyRequest(self, id, uniqueId):
        return self.__encode(f"local 0 {id} {self.requestType['ready']} 0 {uniqueId}")

    def __getLocalReadWriteRequest(self, counter, id, requestType, connection, uniqueId, key, value, flag, length):
        return self.__encode(f"local {counter} {id} {requestType} {connection} {uniqueId} {key} {value} {flag} {length}")

    def __getMappedServer(self, key):
        hashKey = key.encode("utf8")
        h = hashlib.sha256(hashKey)
        return (int(h.hexdigest(), base=16) % self.nControlets)

    def __getRequestForDatalet(self, key):
        return self.__encode(f"get {key}")

    def __getUniqueNumnber(self):
        min = pow(10, 5-1)
        max = pow(10, 5) - 1
        return random.randint(min, max)

    def __setRequestForDatalet(self, key, value, flag, length, counter):
        return self.__encode(f"set {key} {value} {flag} {length} {counter}")

    def __putRequestsInQueue(self, counter, id, requestType, connection, uniqueNumber, key, value, flag=0, length=0):
        self.queue((counter, id, requestType, connection, uniqueNumber, key, value, flag, length ))
        self.queue.sort(key=lambda x:(x[0], x[1]))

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
            return response

        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for Send-Request-To-Datalet : {e}")

    def __sendRequestsToControlet(self, id ,request):
        try:
            controlet = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            controlet.connect((self.controletsInfo[id]['host'], self.controletsInfo[id]['port']))

            controlet.send(("".join(request)).encode(self.encoding))

            response = controlet.recv(self.bufferSize)
            return response
        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for Send-Request-To-Controlet : {e}")
        pass

    def __read(self, connection, key):
        try:
            if self.consistency == 'Eventual' or self.consistency == 'Sequential':
                response = self.__sendRequestsToDatalet(self.id , self.__getRequestForDatalet(key))
                response = response.decode(self.encoding).split(" - ")
                for res in response:
                    connection.send(res.encode(self.encoding))
            elif self.consistency == 'Linearizable':
                uniqueNumber = self.__getUniqueNumnber()
                self.tobAcksRecieved = { uniqueNumber : (0, set())}
                self.__putRequestsInQueue(self.counter, self.id, self.requestType['get'], connection, uniqueNumber, key, 0)
                pass

        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for Read : {e}")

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
                    self.counter = self.counter + 1
                    dataletRequest = self.__setRequestForDatalet(key, value, flag, length, self.counter)
                    for index in self.dataletsInfo:
                        if index != self.id:
                            threading.Thread(target=(self.__sendRequestsToDatalet), args=(index, dataletRequest)).start()
                    #Send its local-datalet update immediately, and send the response
                    response = self.__sendRequestsToDatalet(self.id , dataletRequest )
                    connection.send(response)
                #Else, Forward the request to the mapped server for the object
                else:
                    response = self.__sendRequestsToControlet( mappedId, message )
                    connection.send(response)

            def tob(key, value):
                self.counter = self.counter + 1
                uniqueNumber = self.__getUniqueNumnber()
                self.tobMapping[uniqueNumber] = 0
                self.__putRequestsInQueue(self.counter, self.id, self.requestType['set'], connection, uniqueNumber, key, value, flag, length)

            if self.consistency == 'Eventual':
                eventual(key, value)

            if self.consistency == 'Linearizable' or self.consistency == 'Sequential':
                tob(key, value)

        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for Write : {e}")

    def __tobReadWrite(self, message):
        try:
            counter, id, requestType, connection, uniqueId, key, value, flag, length =  message[1], message[2], message[3], message[4], message[5], message[6], message[7], message[8], message[9]
            self.__putRequestsInQueue(counter, id, requestType, connection, uniqueId, key, value, flag, length)
            pass
        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for handle-tob-read-write : {e}")

    def __tobReady(self, message):
        try:
            uniqueId = message[5]
            self.readyMessagesRecieved.add(uniqueId)
        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for handle-tob-ready : {e}")

    def __tobAcknowledgement(self, message):
        id, uniqueId = message[1], message[5]
        previousAcks = self.tobAcksRecieved[uniqueId]
        if id not in previousAcks:
            self.tobAcksRecieved[uniqueId][0] = self.tobAcksRecieved[uniqueId][0] + 1
            self.tobAcksRecieved[uniqueId][1].add(previousAcks)

    def __performTobReadOperation(self, key, connection=None):
        request = self.__getRequestForDatalet(key)
        response = self.__sendRequestsToDatalet(self.id, request)
        if connection is not None:
            response = response.decode(self.encoding).split(" - ")
            for res in response:
                connection.send(res.encode(self.encoding))

    def __performTobWriteOperation(self, key, value, flag, length, connection):
        dataletRequest = self.__setRequestForDatalet(key, value, flag, length, self.counter)
        response = self.__sendRequestsToDatalet(self.id , dataletRequest )
        if connection is not None:
            connection.send(response)

    def __totalOrderBroadcast(self):
        try:
            counter, id, requestType, connection, uniqueNumber, key, value, flag, length = self.queue[0]

            if requestType == self.requestType['get']:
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
                            self.__performTobReadOperation(key, connection)
                        elif requestType == self.requestType['set']:
                            self.__performTobWriteOperation(key, value, 0, 0, connection)

                        self.queue.pop()

                    #if havent set broadcast message yet, send broadcast message to all other controlets and add to boradcastRequestsSent
                    elif uniqueNumber not in self.broadcastedRequestsSent:
                        controletRequest = self.__getLocalReadWriteRequest(counter, id, requestType, connection, uniqueNumber, key, value, flag, length)
                        for index in self.controletsInfo:
                            if index != self.id:
                                threading.Thread(target=(self.__sendRequestsToControlet), args=(index, controletRequest)).start()
                        self.broadcastedRequestsSent.add(uniqueNumber)
                else:
                    # If ready message is recieved
                    if uniqueNumber in self.readyMessagesRecieved:
                        if requestType == self.requestType['set']:
                            self.__performTobWriteOperation(key, value, flag, length, None)

                        self.queue.pop()
                    # Send acknowledgement for the message
                    elif uniqueNumber not in self.acksSent:
                        controletRequest = self.__getLocalAcknowledgementRequest(self.id, uniqueNumber )
                        threading.Thread(target=(self.__sendRequestsToControlet), args=(id, controletRequest)).start()
                        self.acksSent.add(uniqueNumber)

        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for Write : {e}")

    def __handleRead(self, connection, request):
        request = request.split("\r\n")
        keyString = request[0].split(" ")
        key = keyString[1]
        threading.Thread(target=(self.__read), args=(connection, key)).start()
        pass

    def __handleWrite(self, connection, request):
        threading.Thread(target=(self.__write), args=(connection, request)).start()
        pass

    def __handleTob(self, connection, request):
        message = request.split(" ")
        requestType = message[3]
        if requestType == self.requestType['set'] or requestType == self.requestType['get']:
            threading.Thread(target=(self.__tobReadWrite), args=(connection, message)).start()
        elif requestType == self.requestType['ready']:
            threading.Thread(target=(self.__tobReady), args=(connection, message)).start()
        elif requestType == self.requestType['ack']:
            threading.Thread(target=(self.__tobAcknowledgement), args=(connection, message)).start()

    def run(self):
        try:
            print(f'[Controlet Info] at Node {self.id} : running at port {self.port}')


            if( self.consistency == 'Sequential' or self.consistency == 'Linearizable'):
                threading.Thread(target=(self.__totalOrderBroadcast), args=()).start().th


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
                        self.__handleTob(connection, dataBytes)
                    else:
                        connection.send(b"Invalid request\r\n")
                except Exception as e:
                    print(f"Error at Sequencer server {self.id} __startTcpConnection : ", e)
        except Exception as e:
             print(f"[Controlet Exception] at Node {self.id} for server-running : {e}")





