# 使用Flume进行数据流处理

## Why Need Flume
- Hadoop需要一个消息系统将数据分发到不同存储介质(HDFS, HBase等)

- Hadoop需要一个消息系统做数据缓冲(*Cache*),暂存(*Storage*)和集中(*Aggregate*),否则应对不了巨量数据产生时的压力

- Flume由Agent组成. Agent之间可可以相互组成, 形成Agent Chain.Agent包括如下三个部分:
	1. Source:负责事件(*Event*)接收
	2. Sink: 负责事件删除和转发到下一个Agent
	3. Channel:复制缓存从Source接收来的数据直到被Sink处理掉
	
   	三者关系如下图所示:
	![panel](attachment/img/flume-arch.png)

## Flume适用的地方
- Flume中的数据用Event来进行表示. Event由两部分组成:
	1. Header: String类型的KV格式. 用于数据筛选,分支,优先级等
	2. Body: 实际需要传输的数据
	
- Flume中每个Event都是独立的. 也就是说每个数据不能作为其他数据的一部分. 因此当有这种需求时,Flume不合适

- Flume特别适用于巨大,并发的产生数据传输,存储. 因此对于并发度不高, 或实时性要求不高的情况下, 使用Flume没有意义

## Flume Agent
![panel](attachment/img/agent-flow.png)

### Source,Channel(Interceptor,Processor,Selector)处理流程

![panel](attachment/img/source-channel-flow.png)

1. Source接收Event

2. Source将数据Event推送给Channel Processor

3. Channel Processor将Event传递给Interceptor Chain进行过滤,修改等处理

4. 处理完的Event被传递给Selector

5. 返回Event对应的Channel集合

6. 将Event写入相应的Channel集合. 注意:这是在一个事务(*Transaction*)中

7. 同时将Event写入可选(*Optional*)Channel

### Sink处理流程

![panel](attachment/img/sink-flow.png)

1. Sink Runner运行Sink Group,Sink Group是Sink的集合

2. 每个Sink Group对应一个Sink Processor. 负责从Channel接收Event

3. Sink和Channel可以是1:1,也可以是n:1的关系.其负责从Channel中接收Event发送到下一跳(*next hop*)或写入目的地

## Flume Agent配置
1. Flume Agent采用properties文件形式进行配置. 其格式为:
	`<agent-name>.<component-type>.<component-name>.<configuration-parameter> = <value>`

	其中:
	agent-name: agent名称
	component-type: source,channel,sinkgroups或sink
	component-name: component名称
	configuration-parameter: 配置参数

2. 每个Component都有个类型(*type*). 类型可以用全限定名(*FQCN*),或别名(*Alias*).比如
	`agent1.sources.source1.type = avro` 或
	`agent1.sources.source1.type = org.apache.flume.source.AvroSource`

3. 每个Component可通过实现 `org.apache.flume.conf.Configurable` 接口来获取配置参数的值.

一段典型的agent配置如下:
```
agent.sources = httpSrc
agent.channels = memory1 memory2
agent.sinks = hdfsSink hbaseSink
agent.sources.httpSrc.type = http
agent.sources.httpSrc.channels = memory1 memory2

# Bind to all interfaces
agent.sources.httpSrc.bind = 0.0.0.0
agent.sources.httpSrc.port = 4353

# Removing this line will disable SSL
agent.sources.httpSrc.ssl = true
agent.sources.httpSrc.keystore = /tmp/keystore
agent.sources.httpSrc.keystore-password = UsingFlume
agent.sources.httpSrc.handler = usingflume.ch03.HTTPSourceXMLHandler
agent.sources.httpSrc.handler.insertTimestamp = true
agent.sources.httpSrc.interceptors = hostInterceptor
agent.sources.httpSrc.interceptors.hostInterceptor.type = host

# Initializes a memory channel with default configuration
agent.channels.memory1.type = memory

# Initializes a memory channel with default configuration
agent.channels.memory2.type = memory

# HDFS Sink
agent.sinks.hdfsSink.type = hdfs
agent.sinks.hdfsSink.channel = memory1
agent.sinks.hdfsSink.hdfs.path = /Data/UsingFlume/%{topic}/%Y/%m/%d/%H/%M
agent.sinks.hdfsSink.hdfs.filePrefix = UsingFlumeData
agent.sinks.hbaseSink.type = asynchbase
agent.sinks.hbaseSink.channel = memory2
agent.sinks.hbaseSink.serializer = usingflume.ch05.AsyncHBaseDirectSerializer
agent.sinks.hbaseSink.table = usingFlumeTable
```

## Complex Flow
利用Flume的agent chain以及channel的缓冲功能,可非常方便的实现输入数据的过滤,集中,分支等功能.极大的缓解存储server数据容纳的压力

## Dynamic Route
这实际上是通过 `MultiplexingChannelSelector` 来实现的,`MultiplexingChannelSelector`会依据Event Header值的不同从而导向不同的Channel

## Transactions in Flume Channels
Flume事务指的是:
- Source接收Event并被成功写入到Channel中, 或
- Event从Chanel中删除并被成功Sink转发或存储

由于一个source可能对应有多个Channel,但这时仍处于一个事务中. 当某些channel接收成功而另一些channel接收失败时, 事务会被回滚.这时Flume回向所有channel重发Event,会造成数据重复的情况(*duplicate*).也就是说,Flume保证**At Least Once**的数据保存策略, 需要我们通过Event Header中定义一个唯一标识符(*unique identifier*)来进行后续处理

如果sink转发到下一个agent的source,则event在下一个source commit后,会发送个ACK给上一个agent的sink,sink此时才commit结束sink事务. 如果由于网络的原因, 在timeout时间内source没有发送ACK给上一个sink或ACK丢失, sink会回滚事务并重发.

![panel](attachment/img/sink-to-source-transaction.png)

当agent failed会存储介质不可用时,sink会回滚. 这样数据在channel中就会不停的增长,直到超出内存(MemoryChannel)或磁盘(FileChannel)限制.这时source就会收到ChannelException并触发数据回滚给上一个agent sink或来源.

## Batching
数据在FileChannel中存储时, 存在系统调用`fsync`(将数据从缓存实际刷入到磁盘中);数据在网络传输过程中(source接收或sink发送),存在额外的数据(比如metadata协议数据)等等数据发送. 因此单条数据发送,积少成多,会对性能有较大影响, 这时候应该考虑数据的批量(*Batch*)发送

## Flume 运行
Flume通过 `flume-ng`命令启动, 启动后将一直运行,直到收到 `SIGTERM` 信号
flume配置文件可配置多个agent, 但只通过 `-n agentName` 运行其中的某一个agent. 这非常方便我们将所有agent配置在同一个文件中, 在不同的环境中运行不同的agent

`flume-ng` 实际上是个shell脚本, 会初始化并运行 `flume-env.sh` 脚本

|  环境变量    |  说明   |
| :----------- | :----------: |
| `FLUME_CLASSPATH` | flume的classpath.默认会加载$FLUME_HOME/lib和$FLUME_HOME/plugins.d 中的jar包 |
| `JAVA_OPTS` | JVM参数. 比如内存分配,debug等等 |
| `HADOOP_PREFIX` (or) `HADOOP_HOME` | 可选. Hadoop的环境变量 |
| `HBASE_HOME` | 可选 HBase环境变量 |
[flume-env.sh 环境变量]

|  参数   | 说明     |
| :----------- | :----------: |
| `-n` | agent名称 |
| `-f` | 配置文件. 必选项 |
| `-c` | 配置目录 |
| `--plugins-path` | 插件路径 |
[flume-ng 命令参数]