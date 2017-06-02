# Programming with Apache Spark and Scala

Based on:
* Big Data Analysis with Scala and Spark (https://www.coursera.org/learn/scala-spark-big-data/home/welcome)
* Hadoop course (https://stepik.org/course/Hadoop-Система-для-обработки-больших-объемов-данных-150/syllabus)
* Spark Programming Guide (http://spark.apache.org/docs/latest/programming-guide.html)

## What is Apache Spark

**Apache Spark** is an open-source cluster-computing framework originally developed at the University of California, Berkley's AMPLab. The Spark codebase was later donated to the Apache Software Foundation, which has maintained it since. Spark provides an interface for programming entire clusters with implicit _data parallelism_ and _fault-tolerance_.

## Distribution computing

Distribution introduces important concerns beyond what we had to worry about about when dealing with parallelism in the shared memory case:
* **partial failure:** crash of a subset of machines
* **latency** (memory latency << disk latency << network latency)

## Key ideas of Apache Spark

* keep all data immutable and in-memory
* all operations on data are just functional transformations
* fault tolerance is achieved by replaying functional transformations over original dataset

## Main features of Apache Spark

* iterations and interactive analytics
* processing different types of data (text, graphs, databases)
* batch and stream processing
* 80+ high-level functions for data processing (including map and reduce), i.e. rich API
* in-memory data processing and sharing
* a program is a directed acyclic graph (DAG)

## Disadvantages of the MapReduce and Apache Hadoop

* a lot of interactions with filesystem (HDFS in case of Hadoop) and network
* only map and reduce operations

## Resilient Distributed Dataset (RDD)

RDDs seem a lot like immutable sequential or parallel Scala collections.

* a distributed collection with API similar to List in Scala
* distributed data parallelism model
* immutable
* partitioned over a cluster of nodes
* by default, RDD are recomputed each time you run an action on them

ways for creating RDD:
* transforming an existing RDD
* from a **SparkContext (parallelize, textFile)**

## Operations in Spark
* **transformations** are always _lazy_ and returns new RDD
* **actions** are _eager_ and returns a value or make side-effect

Laziness/eagerness allows to limit network communication.
**Lineage** is a chain of transformations: RDD1 => RDD2 => ... => RDDn.

### Some transformations on one RDD

* map[U](f: T => U): RDD[U]
* flatMap[U](f: T => Seq[U]): RDD[U]
* filter(p: T => Boolean): RDD[T]
* distinct(): RDD[T]
* groupByKey()
* reduceByKey(f: (V, V) => V)
* sort(): RDD[T]

### Transformations of two RDDs

* union(other: RDD[T]): RDD[T]
* intersection(other: RDD[T]): RDD[T]
* subtract(other: RDD[T]): RDD[T]
* cartesian[U](other: RDD[U]): RDD[(T, U)]

### The most common actions

* count(): Long
* collect(): Array[T]
* take(num: Int): Array[T]
* reduce(op: (T, T) => T): T
* foreach(f: T => Unit): Unit
* lookup(k: K)
* save(path: String)

### Other useful RDD Actions

* takeSample(withRepl: Boolean, num: Int): Array[T]
* takeOrdered(num: Int)(implicit ord: Ordering[T]): Array[T]
* saveAsTextFile(path: String): Unit
* saveAsSequenceFile(path: String): Unit

Spark analyzes and optimizes a chain of operations before executing it.

## Shared variables
There is two types of shared variables:
- **broadcast variables:** read-only, caching on each node one times
- **accumulators:** write-only

## Apache Spark Engine

### Main features

- _lightning-fast cluster computing!_
- easy to use (because of rich high-level API)
- API for Java, Scala, Python, R
- additional libraries: SparkSQL, Mlib, GraphX, Spark Streaming
- Master-Workers topology

### It works anywhere

- Hadoop, Mesos, standalone, in cloud
- access to data from different sources: HDFS, Cassandra, HBase, ...

### Program Design:

- **driver program** is a master node
- **driver program** has a **SparkContext**, you write a program for this node
- **driver program** starts **workers**
- **workers** process data
- **driver** sends tasks to **workers** and receives results
- **driver** and **workers** communicate via **cluster manager**
- **cluster manager** allocates resources across cluster, manages scheduling, e.g. YARN/Mesos

### Memory management

- least recently used (LRU)
- Spark allows you to control what is chached in memory
- options for storing RDD: disk storage, memory storage (deserialized and serialized)

### Ways to configure persisting

- in memory as regular Java objects
- on disk as regular Java objects
- in memory as serialized Java objects (more compact)
- on disk as serialized Java objects (more compact)
- both in memory and on disk

To tell Spark to cache an RDD in memory, call **persist()** or **cache()** on it.

- **cache()** uses the default storage level which is in memory as regular Java objects
- **persist()** allows to pass the storage level you'd like as a parameter

## Reduction operations

- **Scala collections:** fold, foldLeft/foldRight, reduce, aggregate
- **Apache Spark:** fold, reduce, aggregate

Operations foldLeft/foldRight are not parallelizable.

## Distributed key-value (K-V) pairs

In the world of large scale data processing and distributed computing it's actually more common to operate on data in the form of K-V pairs.

In Spark, distributed K-V pairs are **Pair RDDs**.

Pair RDDs allows you to act on each key in parallel or regroup data across the network.

### Some of the most important operations for pair RDDs
- groupByKey(): RDD[(K, Iterable[V])]
- reduceByKey(f: (V, V) => V): RDD[(K, V)]
- mapValues[U](f: V => U): RDD[(K, U)] 
- join[W](other: RDD[(K, W)]): RDD[(K, (V, W))]
- leftOuterJoin[W](other: RDD[(K, W)]): RDD[(K, (Optional[V], W))]
- rightOuterJoin[W](other: RDD[(K, W)]): RDD[(K, (V, Optional[W]))]
- keys(): RDD[K]
- countByKey(): Map[K, Long]

### Join operations
The most commonly used operations on Pair RDDs.
- **join** - inner join
- **leftOuterJoin/rightOuterJoin** - outer joins

The key difference between inner and outer joins is what happens to the keys when both RDDs doesn't contains the same key.

**Innter join** returns a new RDD containing combined pairs whose keys are present in both RDDs.

**Outer joins** return a new RDD containing combined pairs whose keys doesn't have to be present in both input RDDs.

## Shuffling

**Shuffling** - moving data from one node to another. It spent a lot of time.

In general, **ReduceByKey** takes less time than **GroupByKey** because in the first case the shuffling is optimized.

By default, Spark uses **hash partitioning** to determine which K-V pair should be sent to which machine.

## Partitioning

Grouping all K-V pairs with the same key requires collecting all K-V pairs with the same key on the same node.

### The data within an RDD is split into several **partitions**:

- tuples in the same partition are always in the same node
- each node in the machine contains one or more partitions
- the number of partitions to use is configurable
- by default, the number of partitions is equals to the total number of cores on all executor nodes
- customizing a partitioning is only possible on Pair RDDs.

### Kinds of partitioning in Spark

- hash partitioning
- range partitioning

### There are two ways to create RDDs with specific partitionings:
- call **partitionBy** on an RDD, providing an explicit **Partitioner**
- using transformation that returns RDDs with specific partitioners

**Important:** the result of partitionBy should be persisted. Otherwise, the partitioning is repeatedly applied each time the partitioned RDD is used. 

By default, when using **sortByKey** a **RangePartitioner** is used. The default partitioner when using **groupByKey** is a **HashPartitioner**.

Operations on Pair RDDs that hold to (and propagate) a partitioner.

- cogroup
- groupWith
- join, leftOuterJoin, rightOuterJoin
- groupByKey
- reduceByKey
- foldByKey
- combineByKey
- partitioBy
- sort
- mapValues (if parent has a partitioner)
- flatMapValues (if parent has a partitioner)
- filter (if parent has a partitioner)

All other operations will produce a result without a partitioner (including map and flatMap).

### Optimizing with partitioners

Partitioning can bring substantial performance gains, especially in the face of shuffles.

A shuffle will occur when the resulting RDD depends on other elements from the same RDD or another RDD.

Operations that might cause a shuffle:
- cogroup
- groupWith
- join, leftOuterJoin, rightOuterJoin
- groupByKey, reduceByKey, combineBykey
- distinct
- intersection
- repartition
- coalesce

### Two examples

- **reduceByKey** running on a pre-partitioned RDD will cause the values to be computed locally, requiring only the final reduced value has to be sent from the worker to the driver
- **join** called on two pre-partitioned RDDs with the same partitioner and cached on the same node will cause the operation will be computed locally, with no shuffling across the network

**Conclusion:** how your data is organized on the cluster, and what operations you're doing with it matters!

## Lineage

Computations on RDD are represented as lineage graph (DAG).

### RDD are represented as:

- **partitions**, atomic pieces of dataset
- **dependencies**, models relationship between this RDD and its partitions and with the RDD it was derived from
- **a function** for computing the dataset based on its parent RDDs
- **metadata** about its partitioning schema and data replacement
 
### Two kinds of dependencies:

- **Narrow dependencies**, each partition of the parent RDD is used by at most one partition of the child RDD. It's fast, no shuffle necessary.
- **Wide dependencies**, each partition of the parent RDD may be depended on by multiple child partitions. It's slow, requires all or some data to be shuffled over the network.

### Lineages and Fault tolerance

Lingeages graphs are the key to fault tolerance in Spark.

Some ideas from **functional programming** used in Spark:
- RDDs are immutable
- using higher-order functions: map, filter, reduce
- a function for computing the dataset based on its parent RDDs also is a part of an RDD's representation

**It allows to recover from failures by recomputing lost partitions from lineage graphs.**

## Structured vs Unstructured data

Given a bit of extra structural information, Spark can do optimization for you.

All data isn't equal, structually. It falls on a spectrum from unstructured to structured.

**Unstructured**------------------**Semi-structured**------------------**Structured**

Examples:
- **Structured:** a table in a database
- **Semi-structured:** JSON, XML (self-describing)
- **Unstructured:** log files, images

Spark and regular RDDs don't know anything about the schema of the data it's dealing with.

The same can be said about computations.

Not much structured data are difficult to aggressively optimization.