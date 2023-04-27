from multiprocessing import Process
import socket
import threading

class Datalet(Process):
    def __init__(self, id, host, port):
        super(Datalet, self).__init__()
        self.id = id
        self.host = host
        self.port = port
        self.kvStore = {}

        self.bufferSize = 1024
        self.encoding = 'utf8'

    def __read(self, connection, key):
        try:
            response = ''
            if key not in self.kvStore:
                response = 'None'
            else:
                response = self.kvStore[key][1]

            response = response.encode(self.encoding)
            connection.send(response)
        except Exception as e:
            print(f"[Datalet Exception] at Node {self.id} for Read : {e}")

    def __write(self, connection, key, value, counter):
        try:
            if key not in self.kvStore or (self.kvStore[key][0] < counter):
                threadLockHandle.acquire()
                self.kvStore[key] = (counter, value)
                threadLockHandle.release()

            response = b'ACK'
            connection.send(response)
        except Exception as e:
            print(f"[Datalet Exception] at Node {self.id} for Read : {e}")

    def __fetchKey(self, message):
        return message.split(" ")[1]

    def __fetchValue(self, message):
        return message.split(" ")[2]

    def __fetchCounter(self, message):
        return int(message.split(" ")[3])

    def run(self):
        print(f'[Datalet Info] at Node {self.id} : running at port {self.port}')
        global threadLockHandle
        threadLockHandle = threading.Lock()

        try:
            server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            server.bind((self.host, self.port))

            server.listen()

            while True:
                try:
                    connection, address = server.accept()
                    # print('connection accepted at', self.host, self.port)
                    request = connection.recv(self.bufferSize)
                    request = request.decode(self.encoding)

                    if 'get' in request:
                        threading.Thread(target=(self.__read), args=(connection, self.__fetchKey(request))).start()
                    elif 'set' in request:
                        threading.Thread(target=(self.__write), args=(connection, self.__fetchKey(request), self.__fetchValue(request), self.__fetchCounter(request))).start()
                    else:
                        connection.send(b"Invalid request\r\n")
                except Exception as e:
                    print(f"Error at Sequencer server {self.id} __startTcpConnection : ", e)
        except Exception as e:
             print(f"[Datalet Exception] at Node {self.id} for server : {e}")