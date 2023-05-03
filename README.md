# Consistency-DistributedKeyValueStorage
## INTRODUCTION

It is a distributed key-value server, which implements different consistency schemes: Eventual, Sequential, Linearizable.

This system takes the reference from BespoKV: Application Tailored Scale-Out
Key-Value Stores , for the architecture.


## HOW TO RUN
RUN
- Eventual Testing - python3 eventualTest.py
- Sequential Testing - python3 sequentialTest.py
- Linear Testing - python3 linearTest.py


## EVENTUAL CONSISTENCY

Eventual consistency is a model of consistency used in distributed systems where data may not be immediately consistent across all nodes.
It is based on the idea that data updates will eventually propagate and be consistent across all nodes, although this may take some time.

### IMPLEMENTATION AND ARCHITECTURE :

Algorithm: Local Write Protocol With Probabilistic Mapping

Probabilistic Mapping means that for each object(key), we are calculating the probability for  the assigned replica for that object.

GET(key):
- Controlet receives the get request from the client.
- Controlet connects to its local datalet, and sends the response to the client.

SET(key, value):
- Controlet receives the get request from the client.
- It calculates the probable replica for that object(key) by using the concept of probabilistic Mapping.
- If the current node is the assigned replica,
    It connects with its local datalet and requests SET operation, which updates its local storage.
    It then, returns the result to the client and Connects with all other datalets, and requests SET operation asynchronously.

	If not, it forwards the request to the assigned replica(controlet), and when it receives the response, it sends the response from the client

![eventual](https://user-images.githubusercontent.com/95732659/235814032-67f4b108-5414-4bdf-9b82-f1ff5888a5fa.png)

### TESTING:

Test1 shows:
It performs a single write operation SET(key, value ) on one replica.
Then, it waits for some time.
Then, it performs GET(key) on all the replicas, and then, finds the same key and value on the same replicas.

It shows that the asynchronous calls to all the datalets is working, and every replica is eventually synchronised.

<img width="610" alt="eventual-1" src="https://user-images.githubusercontent.com/95732659/235814048-b70b3f03-ad34-48cb-91a0-c4a223537c29.png">


Test 2 shows Stale Reads:
It sends the write request to a replica SET(key, value)
It then, read the same key GET(key), from all the replicas immediately, which shows the different value, which actually shows the stale reads
Then, it waits for some time.
It then, again reads the same key GET(key), from all the replicas, which now shows the same value.

Hence, it shows that eventually all replicas are synchronized.
We get to see stale Reads, when we are doing Read immediately, but eventually they are becoming the same across all replicas.

<img width="682" alt="eventual-2" src="https://user-images.githubusercontent.com/95732659/235814069-3e74e052-87ef-42a3-acad-d8b0c60a77cd.png">


## SEQUENTIAL CONSISTENCY

Sequential consistency is a model of consistency used in distributed systems where data must be consistent across all nodes at all times.
It is based on the idea that all operations on shared data must appear to execute in a sequential order that is consistent with the order in which they were initiated.
In sequential consistency, operations on shared data must be globally ordered, and all nodes must agree on the order of the operations.

### IMPLEMENTATION AND ARCHITECTURE

Algorithm: Local Read Protocol , Total Order Broadcast with Lamport Clocks.

TOTAL ORDER BROADCAST(QUEUE)
There is always a thread running in the background, which is keeping track of all the requests in the queue, which controls the sequence of operations being performed.
- It interrogates the first item of the queue.
- If it belongs to the same node, It broadcasts the same message to all the other nodes in the system, and waits for their ACKs.
- If it doesn’t belong to the same node, then it sends the ACK to the node which broadcasted the message.
- When the node receives ACKs from all the other nodes in the system, it sends READY message to all other controlets, and executes its operation and dequeue it  and send result back to client
- When a node receives a READY message, it executes the operation, and dequeue it.

GET(key):
We are implementing Local Read Protocol, for the get operation.
- Controlet receives the get request from the client.
- Controlet connects to its local datalet, and sends the response to the client.

SET(key, value):
We are implementing Total Order Broadcast with Lamport clocks, for the set operation.

- Controlet receives the set request from the client.
- It puts the get request into a queue, and increments its clock.
- It then sorts the queue in accordance with the lamport clock.
- Now, the total order broadcast thread running in the background, performs in accordance.

In the diagram below, we are showing steps for
- GET(key) - Local Read
- SET(key, value) - Total Order Broadcast

![sequential](https://user-images.githubusercontent.com/95732659/235814110-f0a6da85-8cef-4e3c-afff-156dffd5dbf6.png)


### TESTING:
- It is sending multiple SET(key, value ) requests to multiple replicas.
- Sending multiple GET(key) requests to the multiple replicas.
It is then Observing the logs of different nodes,
Where it shows the order of all the set requests the same, which is the purpose of TOB on the set operation.
Hence, it proves the algorithm.


<img width="780" alt="sequential-1" src="https://user-images.githubusercontent.com/95732659/235814130-c56626a5-d3ae-4dcb-bd02-bfd4593b74aa.png">

<img width="376" alt="sequential-2" src="https://user-images.githubusercontent.com/95732659/235814136-49121fe0-e648-4f2e-a9bb-8c3871e99295.png">
<img width="372" alt="sequential-4" src="https://user-images.githubusercontent.com/95732659/235814141-24dbfb38-d23e-4eae-a517-626e1d0ad2bf.png">


## LINEARIZABLE CONSISTENCY

Linearizable consistency is a model of consistency used in distributed systems where data appears to be updated atomically, as if there were a single copy of the data.
It is based on the idea that all operations on shared data must appear to execute atomically, as if they occurred at a single point in time.
In linearizable consistency, each operation on shared data is assigned a unique timestamp, and all nodes must agree on the order of the operations.

### IMPLEMENTATION AND ARCHITECTURE

Algorithm: Total Order Broadcast with Lamport Clocks.

TOTAL ORDER BROADCAST(QUEUE)
- There is always a thread running in the background, which is keeping track of all the requests in the queue, which controls the sequence of operations being performed.
- It interrogates the first item of the queue.
- If it belongs to the same node, It broadcasts the same message to all the other nodes in the system, and waits for their ACKs.
- If it doesn’t belong to the same node, then it sends the ACK to the node which broadcasted the message.
- When the node receives ACKs from all the other nodes in the system, it sends READY message to all other controlets, and executes its operation and dequeue it  and send result back to client
- When a node receives a READY message, it executes the operation, and dequeue it.

GET(key) / SET(key, value):
We are implementing Total Order Broadcast with Lamport clocks, for the set operation.

- Controlet receives the set request from the client.
- It puts the get request into a queue, and increments its clock.
- It then sorts the queue in accordance with the lamport clock.
- Now, the total order broadcast thread running in the background, performs in accordance.

In the diagram below, we are showing steps for
- GET(key) - Total Order Broadcast
- SET(key, value) - Total Order Broadcast

![linearizable](https://user-images.githubusercontent.com/95732659/235814161-d5ea3163-0530-4b5f-aac8-6ea50c0638c9.png)


### TESTING:
- It is sending multiple SET(key, value ) requests to multiple replicas.
- Sending multiple GET(key) requests to the multiple replicas.


<img width="437" alt="liner-1" src="https://user-images.githubusercontent.com/95732659/235814176-cd08cf30-fd55-43e5-b265-05211556ee50.png"><img width="369" alt="linear-2" src="https://user-images.githubusercontent.com/95732659/235814184-6483f8b0-58dc-4307-a9d1-705ab5b8c8d5.png">

<img width="461" alt="linear-3" src="https://user-images.githubusercontent.com/95732659/235814187-1849d4a8-623c-4263-978c-68b871724b7b.png">

It is then Observing the logs of different nodes,
Where it shows the order of all the set requests the same, which is the purpose of TOB on the set operation.
Hence, it proves the algorithm.

## PERFORMANCE TESTING

Load tested all 3 consistencies:
- With 100 SET(key, value) requests
- With 100 GET(key) requests
- Total 100 SET/GET requests

<img width="750" alt="Screen Shot 2023-05-02 at 8 40 36 PM" src="https://user-images.githubusercontent.com/95732659/235814196-9b4dbf40-d931-4b12-a2f7-1f8f1abdfcdd.png">

![WhatsApp Image 2023-05-02 at 7 40 05 PM](https://user-images.githubusercontent.com/95732659/235814204-2f2b9fec-7589-4a7f-8b3a-8ee7fe11ef55.jpeg)

Outcomes:
With the increase in the number of replicas, performance slows down i.e. time increases.
Total Order Broadcast also becomes slow with increase in replicas.


## MAIN CHALLENGES

1. Poor performance of Total Order Broadcast, with increase in number of replicas.
2. Handling the race conditions is a bit tricky in Total Order Broadcast.
3. Maintaining the internal connections (Controlet- Controlet), needs careful consideration.

## LIMITATIONS

1. Due to the lack of logic that ensures the data (value) in the set persists across TCP frames, the server is unable to handle payloads larger than 4096 bytes. As a result, any data exceeding 3700 bytes would be rejected by the server.
2. Fault-tolerance is not handled. In case of any node failure, the system is unreliable.

