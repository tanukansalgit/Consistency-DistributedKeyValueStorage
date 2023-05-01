import socket
from controlet import Controlet
from datalet import Datalet
import time

class Initialiser():
    def __init__(self, consistency, numberOfReplicas):
        self.consistency = consistency
        self.nReplicas = numberOfReplicas
        self.datalets = {}
        self.controlets = {}

        self.host = '127.0.0.1'

        self.__fetchServerDetails()
        self.__runServers()

        pass

    def __getRandomPortNumber(self):
        connection = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        connection.bind(('', 0))
        _, port = connection.getsockname()
        connection.close()
        return port

    def getReplicasInfo(self):
        return {'controlets' : self.controlets, 'datalets': self.datalets}

    def __fetchServerDetails(self):
        for i in range(1, self.nReplicas + 1):
           self.datalets[i] = { 'host': self.host , 'port' : self.__getRandomPortNumber() }
           self.controlets[i] = { 'host': self.host , 'port' : self.__getRandomPortNumber() }

    def __runServers(self):
        for index in self.controlets:
            host, port = self.controlets[index]['host'] , self.controlets[index]['port']
            Controlet(index, self.consistency ,host, port, self.controlets, self.datalets, self.nReplicas).start()

        for index in self.datalets:
            host, port = self.datalets[index]['host'] , self.datalets[index]['port']
            Datalet(index, host, port, self.consistency).start()

        time.sleep(5)