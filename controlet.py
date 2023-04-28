from multiprocessing import Process
import socket
import threading
import hashlib

class Controlet(Process):
    def __init__(self, id, consistency, host, port, controletsInfo, dataletsInfo, nControlets):
        super(Controlet, self).__init__()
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
        pass

    def __sendRequestsToDatalet(self, id , request):
        try:
            datalet = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            datalet.connect((self.dataletsInfo[id]['host'], self.dataletsInfo[id]['port']))

            datalet.send(request)

            response = datalet.recv(self.bufferSize)
            return response

        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for Send-Request-To-Datalet : {e}")
        pass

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
            if self.consistency == 'Eventual':
                response = self.__sendRequestsToDatalet(self.id , self.__getRequestForDatalet(key))
                response = response.decode(self.encoding).split(" - ")
                for res in response:
                    connection.send(res.encode(self.encoding))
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

            if self.consistency == 'Eventual':
                eventual(key, value)

        except Exception as e:
            print(f"[Controlet Exception] at Node {self.id} for Write : {e}")

    def __getMappedServer(self, key):
        hashKey = key.encode("utf8")
        h = hashlib.sha256(hashKey)

        return (int(h.hexdigest(), base=16) % self.nControlets)

    def __getRequestForDatalet(self, key):
        return self.__encode(f"get {key}")


    def __setRequestForDatalet(self, key, value, flag, length, counter):
        return self.__encode(f"set {key} {value} {flag} {length} {counter}")

    def __encode(self, request):
        return request.encode(self.encoding)

    def __decode(self, request):
        return request.decode(self.encoding)

    def __fetchKey(self, message):
        return message.split(" ")[1]

    def __fetchValue(self, message):
        return message.split(" ")[2]

    def __recieveData(self, connection):
        data = b''
        while(1):
            chunk = connection.recv(self.bufferSize)
            data = data+ chunk
            if len(chunk) < self.bufferSize:
                break
        return data.decode(self.encoding)

    def __handleRead(self, connection, request):
        request = request.split("\r\n")
        keyString = request[0].split(" ")
        key = keyString[1]
        threading.Thread(target=(self.__read), args=(connection, key)).start()
        pass

    def __handleWrite(self, connection, request):
        threading.Thread(target=(self.__write), args=(connection, request)).start()
        pass

    def handleRequest(self, connection, request):
        pass

    def run(self):
        try:
            print(f'[Controlet Info] at Node {self.id} : running at port {self.port}')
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
                    else:
                        connection.send(b"Invalid request\r\n")
                except Exception as e:
                    print(f"Error at Sequencer server {self.id} __startTcpConnection : ", e)
        except Exception as e:
             print(f"[Controlet Exception] at Node {self.id} for server-running : {e}")





