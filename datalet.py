from multiprocessing import Process
import socket
import threading

EVENTUAL_CONSISTENCY = 'eventual'

class Datalet(Process):
    def __init__(self, id, host, port, consistency):
        super(Datalet, self).__init__()
        self.id = id
        self.host = host
        self.port = port
        self.consistency = consistency
        self.kvStore = {}

        self.bufferSize = 4096
        self.encoding = 'utf8'
        self.endString = "\r\n"
        self.responseMessages = {
            "stored" : "STORED",
            "notStored" : "NOT_STORED",
            "end" : "END"
        }

    def __read(self, connection, key):
        try:
            response = ''
            if key not in self.kvStore:
                response = f"{self.responseMessages['end']}{self.endString}"
            else:
                value = self.kvStore[key][1]
                response = f"VALUE {key} {value[1]} {value[2]}{self.endString} - {value[0]}{self.endString} - {self.responseMessages['end']}{self.endString}"

            connection.send(response.encode(self.encoding))
        except Exception as e:
            print(f"[Datalet Exception] at Node {self.id} for Read : {e}")

    def __write(self, connection, key, value, counter):
        try:
            if self.consistency == EVENTUAL_CONSISTENCY and key in self.kvStore and (self.kvStore[key][0] >= counter):
                response = self.responseMessages['notStored'] + self.endString
            else:
                threadLockHandle.acquire()
                self.kvStore[key] = (counter, value)
                threadLockHandle.release()
                response = self.responseMessages['stored'] + self.endString

            connection.send(response.encode())
        except Exception as e:
            print(f"[Datalet Exception] at Node {self.id} for Read : {e}")

    def __fetchKey(self, message):
        return message.split(" ")[1]

    def __fetchValue(self, message):
        message = message.split(" ")
        return [message[2], message[3], message[4]]

    def __fetchCounter(self, message):
        return int(message.split(" ")[5])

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