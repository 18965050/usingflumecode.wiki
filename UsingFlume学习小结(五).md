# Sink
sink是用来不停轮询(*poll*)channel中的数据并处理的.sink必须和source结对使用. 比如*org.apache.flume.source.AvroSource*对应*org.apache.flume.sink.AvroSink*

sink可以归属于某个sinkgroup. 如果没有指定, 这每个sink对应一个自己的sinkgroup

sink与channel是1:1或n:1的关系. sink在flume中也不是必须要配置的

## Sink生命周期

sink采用poll方式从channel中take数据进行处理. 也就是说当状态为 *Status.READY* 时,表明sink可以处理数据;当状态为*Status.BACKOFF*时,会等待一段时间后再处理(应该是在一个无限循环中检测状态是否为*Status.READY*)

|  参数   |     说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | sink类型.可以是全限定名或是别名 |
| <font color="red">channel</font> | 对应的channel |

[sink必配参数]

## Sink性能优化
- 每个sink都是由对应的SinkRunner在自身的线程中运行的.由于I/O阻塞(*Blocking*)的影响,因此建议多启动几个sink,指向同一目的地.
- 批次(*Batching*), 压缩(*Compress*), 序列化方式(*Serializer*)等其他形式的优化

## HDFS Sink
HDFS Sink是一个配置比较复杂的Sink,其用于将channel event存储到Hadoop HDFS中. 其配置项中有很多转义(用%表示)字符,对日期时间格式也有套自己的规范.

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.sink.hdfs.HDFSEventSink*或是别名 *hdfs*. |
| <font color="blue">hdfs.path</font> | -| HDFS对应目录, 注意:允许转义字符(%) |
| <font color="blue">hdfs.filePrefix</font> | FlumeData | 文件前缀 |
| <font color="blue">hdfs.fileSuffix</font> | -| 文件后缀 |
| <font color="blue">hdfs.inUsePrefix</font> | -| 正在被HDFS Sink写入的文件名前缀 |
| <font color="blue">hdfs.inUseSuffix</font> | .tmp | 正在被HDFS Sink写入的文件名后缀 |
| <font color="blue">hdfs.timeZone</font> | - | 时区.可用于bucket(*bucket可被认为HDFS Sink往 HDFS写入目录*)目录创建使用 |
| <font color="blue">hdfs.rollInterval</font> | 30 | 文件填卷(roll)的时间间隔. 单位: *s* |
| <font color="blue">hdfs.rollSize</font> | 1024 | 文件填卷的数量限制|
| <font color="blue">hdfs.batchSize</font> | 100 | 批次处理数量|
| <font color="blue">hdfs.idleTimeout</font> | 100 | 文件关闭前的等待超时时常.0表示不启用.单位: *s*|
| <font color="blue">hdfs.fileType</font> | SequenceFile | 文件格式. 设置值有: *SequenceFile, DataStream, CompressedStream*|
| <font color="blue">hdfs.codeC</font> | - | 数据压缩方式. 设置值有 *gzip, bzip2, lzo, lzop, or snappy*|
| <font color="blue">hdfs.maxOpenFiles</font> | 5000 | HDFSSink能同时打开的文件最大数量|
| <font color="blue">hdfs.callTimeout</font> | 10000 | HDFS操作超时时长. 单位: *ms*|
| <font color="blue">hdfs.threadsPoolSize</font> | 10 | HDFS操作线程池容量|
| <font color="blue">hdfs.rollTimerPoolSize</font> | 1 | HDFS文件填卷使用的线程数|
| <font color="blue">hdfs.kerberosPrincipal</font> | - | Kerberos规则|
| <font color="blue">hdfs.kerberosKeytab</font> | - | Kerberos keytab 文件目录|
| <font color="blue">hdfs.proxyUser</font> | - | 代理用户. 为 *none* 表示flume数据写入使用当前人|
| <font color="blue">hdfs.useLocalTimeStamp</font> | false | 是否使用当地时间|
| <font color="blue">hdfs.round</font> | false | Event中的时间是否需要取整(*round down*)|
| <font color="blue">hdfs.roundUnit</font> | second | 时间取整单位.包括: *second, minute, hour*|
| <font color="blue">hdfs.roundValue</font> | 1 | 时间取整单位|
| <font color="blue">serializer</font> | TEXT | 序列化方式. 其他序列化方式包括 *AVRO_EVENT, HEADER_AND_TEXT*|
| <font color="blue">serializer.*</font> | - | 序列化参数配置|

[HDFS sink配置参数]

## Kerberos, HDFS, and HBase Sinks
此部分内容略

## 编写自己的序列化器
Flume中提供了 *org.apache.flume.serialization.EventSerializer* 接口, 可非常方便的编写自己的序列化器.
```
package org.apache.flume.serialization;

public interface EventSerializer {

	public static String CTX_PREFIX = "serializer.";

	/**/
	public void afterCreate() throws IOException;

	public void afterReopen() throws IOException;

	public void write(Event event) throws IOException;

	public void flush() throws IOException;

	public void beforeClose() throws IOException;

	public boolean supportsReopen();
	
	/*构造器*/
	public interface Builder {
	public EventSerializer build(Context context, OutputStream out);
	}
}
```

## HBase Sink


|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.sink.hbase.HBaseSink*或是别名 *hbase*. |
| <font color="blue">table</font> | -| Sink写入的表(对应数据库中的DataBase) |
| <font color="blue">columnFamily</font> | - | Sink写入的ColumnFamily(对应数据库中的Table) |
| <font color="blue">batchSize</font> | 100| 批次大小 |
| <font color="blue">zookeeperQuorum</font> | /hbase| hbase zookeeper中的父节点 |
| <font color="blue">znodeParent</font> | .tmp | 正在被HDFS Sink写入的文件名后缀 |
| <font color="blue">serializer</font> | SimpleHbaseEventSerializer for HBase Sink,SimpleAsyncHbaseEventSerializer for Async HBase Sink |序列化方式 | 
| <font color="blue">serializer.*</font> | - |序列化参数配置 | 

[HBase sink配置参数]

## RPC Sink

### Avro Sink

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.sink.AvroSink*或是别名 *avro*. |
| <font color="red">hostname</font> | -| 主机名 |
| <font color="red">port</font> | - | 端口号 |
| <font color="blue">batch-size</font> | 100| 批次大小 |
| <font color="blue">compression-type</font> | -| 压缩格式.不填表示不压缩.deflate表示zlib格式 |
| <font color="blue">compression-level</font> | 6 | 压缩等级.范围: *1~9*. 数字越大,压缩率越高 |
| <font color="blue">connect-timeout</font> | 20000 |连接超时.指的是连接建立到握手完成实现的超时时长. 单位: *ms* | 
| <font color="blue">request-timeout</font> | 20000 |请求超时 | 
| <font color="blue">ssl</font> | false |是否使用ssl |
| <font color="blue">trust-all-certs</font> | false |true情况下所有ssl证书均被接受 | 
| <font color="blue">truststore</font> | - |授信库地址. 未设置则使用JDK默认的授信库 |
| <font color="blue">truststore-password</font> | - |授信库秘钥 |
| <font color="blue">truststore-type</font> | JKS |Java授信库类型 |
| <font color="blue">reset-connection-interval</font> | - |重新连接的时间间隔 |

[avro sink配置参数]


### Thrift Sink

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.sink.ThriftSink*或是别名 *thrift*. |
| <font color="red">hostname</font> | -| 主机名 |
| <font color="red">port</font> | - | 端口号 |
| <font color="blue">batch-size</font> | 100| 批次大小 |
| <font color="blue">request-timeout</font> | 20000 |请求超时 | 
| <font color="blue">reset-connection-interval</font> | - |重新连接的时间间隔 |
| <font color="blue">maxConnections</font> | 5 |最大连接数 | 

[thrift sink配置参数]

### Morphline Solr Sink
略

### Elastic Search Sink
略

## Other Sinks

### Null Sink
null sink从channel中接收Event并直接丢弃掉(*discard*)

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.sink.NullSink*或是别名 *null*. |
| <font color="blue">batch-size</font> | 100| 批次大小 |
| <font color="blue">logEveryNEvents</font> | 10000 |经过多少个event后记录日志 | 

[null sink配置参数]

### Rolling File Sink

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.sink.RollingFileSink*或是别名 *file_roll*. |
| <font color="blue">sink.batchSize</font> | 100| 批次大小 |
| <font color="blue">sink.directory</font> | - |sink写路径 | 
| <font color="blue">sink.rollInterval</font> | 30 |多长时间进行填卷(*rolling*). 单位: *s* |
| <font color="blue">sink.serializer</font> | TEXT |序列化器 | 
| <font color="blue">sink.serializer.*</font> | TEXT |序列化器参数配置 | 

[rolling file sink配置参数]

### Logger Sink
Logger Sink使用log4j配置文件来进行日志记录

## 自定义Sink
Sink和Polling Source的流程类似, 由SinkRunner来运行.通过判断状态(*Status.READY, Status.BACKOFF*)
Flume中已经有 *org.apache.flume.Sink* 和 *org.apache.flume.sink.AbstractSink*, 可方便自定义Sink实现


