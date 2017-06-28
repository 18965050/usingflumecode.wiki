# Source

## Lifecycle of a Source

|  参数       |   说明    |
| :---------- | :----------: |
| <font color="red">type [^1]</font> | 可以是全限定名(*FQCN*)或是别名.内建的或是作为plugin安装的 |
| <font color="red">channels</font> | space-separated channel集合 |
| <font color="blue">interceptors [^2]</font> | space-separated的拦截器链. 一个source可有多个拦截器 |
| <font color="blue">interceptors.&lt;interceptor_name&gt;.*</font> | 特定拦截器参数配置 |
| <font color="blue">selector</font> | 选择器. 可使用全限定名(*FQCN*)或是别名.一个source只能有一个选择器 默认为*ReplicatingChannelSelector* |
| <font color="blue">selector.*</font> | 选择器参数配置 |
[source的配置参数]

由于agent配置是动态更新的,因此要求agent中的source必须是无状态的,否则不能正常工作


## Avro Source

|  参数       |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.source.AvroSource* 或是别名 *avro*. |
| <font color="red">bind</font> | - | 绑定的IP或域名. 如果不区分网卡,使用 *0.0.0.0* |
| <font color="red">port</font> | - |绑定端口 |
| <font color="blue">threads</font> | infinity | 接收数据最大线程数.只要JVM运行, 否则不限制 |
| <font color="blue">ssl</font> | false | 是否使用SSL.需和数据来源匹配 |
| <font color="blue">keystore</font> | - | SSL秘钥库路径 |
| <font color="blue">keystore-password</font> | - | SSL秘钥库访问密码 |
| <font color="blue">keystore-type</font> | JKS |SSL秘钥库类型. |
| <font color="blue">compression-type</font> | - |压缩类型. 默认数据不压缩; 压缩目前只支持 `zlib` 格式,需设置为`deflate` |
[avro source配置参数]

## Thrift Source

|  参数       |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - |可以是全限定名 *`org.apache.flume.source.ThriftSource`*或是别名 *thrift*. |
| <font color="red">bind</font> | - |绑定的IP或域名. 如果不区分网卡,使用 *`0.0.0.0`* |
| <font color="red">port</font> | - |绑定端口 |
| <font color="blue">threads</font> | - | 接收数据最大线程数.如果fume版本低于1.4,这个值建议不要配置.只要JVM运行, 否则不限制 |

[thrift source配置参数]

## HTTP Source[^3]

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.source.http.HttpSource* 或是别名 *http*. |
| <font color="red">bind</font> | - | 绑定的IP或域名. 如果不区分网卡,使用 *0.0.0.0* |
| <font color="red">port</font> | - | 绑定端口 |
| <font color="blue">enableSSL</font> | false | 是否启用SSL |
| <font color="blue">keystore</font> | - | SSL秘钥库路径 |
| <font color="blue">keystorePassword</font> | - |SSL秘钥库访问密码 |
| <font color="blue">handler</font> | JSONHandler| 将HTTP请求转换为Flume Event的处理器. |
| <font color="blue">handler.*</font> | - | 处理器参数配置 |

[thrift source配置参数]

### 自定义HTTP Source Handler
Flume已经提供了一个方便的接口 *org.apache.flume.source.http.HTTPSourceHandler*, 只要实现此接口即可.
```
package org.apache.flume.source.http;

public interface HTTPSourceHandler extends Configurable {
	public List<Event> getEvents(HttpServletRequest request) throws
		HTTPBadRequestException, Exception;
}
```
如果请求不正确, 请抛出`HTTPBadRequestException`,这个exception会转换为400 error code给HTTP请求.抛出其他错误, 则会返回500 error code给HTTP请求.

## Spooling Directory Source
spooling directory source使用有两个条件:
- 文件是不可变的(*immutable*)
- 文件名称不可被重用(*reused*)

spolling directory source处理完一个文件后, 可以删除文件,或重命名这个文件

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.source.SpoolDirectorySource*或是别名 *spooldir*. |
| <font color="red">spoolDir</font> | - | spool目录.子目录不会被扫描 |
| <font color="blue">batchSize</font> | 100| 一次事务最大处理的批次条数 |
| <font color="blue">ignorePattern</font> | ^$ | 忽略处理的正则表达 |
| <font color="blue">deletePolicy</font> | never| 对已删除文件的删除策略. never或immediate. never会根据`fileSuffix` 重命名文件, immediate会删除文件 |
| <font color="blue">fileSuffix</font> | .COMPLETED| 处理过文件的后缀标示. 注意自定义后缀需要加"." |
| <font color="blue">fileHeader</font> | false| true情况下会将文件名添加到Event Header中 |
| <font color="blue">fileHeaderKey</font> | file | fileHeader为true时,对应的key |
| <font color="blue">trackerDir</font> |.flumespool| 存放文件元数据信息.用于source重启时知道从何读取 |
| <font color="blue">deserializer</font> |line| 数据读取的反序列化方式. 可为全限定名(*org.apache.flume.serialization.LineDeserializer*)或别名 |
| <font color="blue">deserializer.*</font> |-| 反序列化参数配置 |
| <font color="blue">inputCharset</font> |UTF-8| 反序列化时的编码方式 |

[spolling directory source配置参数]

### 自定义反序列化器
Flume内部已提供接口 *org.apache.flume.serialization.EventDeserializer* 以及 *org.apache.flume.serialization.EventDeserializer$Builder*, 可方便快速实现反序列化器

### LineDeserializer
|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="blue">outputCharset</font> | UTF-8 | 反序列化时的编码方式 |
| <font color="blue">maxLineLength</font> | 2048 | 每行最大字符.超过将被截取 |

[LineDeserializer配置参数]

### AvroDeserializer
|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="blue">schemaType</font> | flume.avro.schema.hash | 可被设置为 *flume.avro.schema.hash* 或 *flume.avro.schema.literal*.如果设置为 *flume.avro.schema.hash*, 会在Event Header中添加以此作为key的64位Rabin印记;如果设置为 *flume.avro.schema.literal* ,会在Event Header中添加以此作为key的JSON序列化串|

[AvroDeserializer配置参数]

## Syslog Source
|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | *syslogudp(org.apache.flume.source.SyslogUDPSource)* 或 *multiport_syslogtcp(org.apache.flume.source.MultiportSyslogTCPSource)* |
| <font color="red">host</font> | - | 绑定的IP或域名. 如果不区分网卡,使用 *0.0.0.0* |
| <font color="blue">keepFields</font> | false | true情况下,syslog消息会被添加到Event Header中 |
| <font color="blue">port [^4]</font> | - | 绑定端口号 |
| <font color="blue">ports [^5]</font> | - | space-separated的绑定端口号 |
| <font color="blue">charset.default [^5]</font> | UTF-8 | 编码方式 |
| <font color="blue">charset.port.&lt;port&gt; [^5]</font> | - | 特定端口的编码方式 |
| <font color="blue">eventSize</font> [^5] | 2500 | Event最大限制.单位 *bytes* |
| <font color="blue">batchSize</font> [^5] | 100 | Event缓存批次条目 |
| <font color="blue">readBufferSize</font> [^5] | 1024 | 缓冲区大小 |
| <font color="blue">numProcessors</font> [^5] | - | 并发处理器个数 |

[syslog source配置参数]

由于syslog使用UDP协议, 是一种 *Fire & Forget* 的协议,因此可能会存在数据丢失的情况 

## Exec Source

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.source.ExecSource*或是别名 *exec*. |
| <font color="red">command</font> | - | 运行的命令 |
| <font color="blue">restart</font> | false| true情况下如果进程死掉会尝试重启 |
| <font color="blue">restartThrottle</font> | 10000 | restart为true情况下, 重启前等待的时间.单位 *ms* |
| <font color="blue">logStdErr</font> | false| true情况下, 错误流也会被转换为Event |
| <font color="blue">batchSize</font> | 20| 批次条目 |
| <font color="blue">batchTimeout</font> | 3000| 批次间隔时间. 单位: *ms* |
| <font color="blue">charset</font> | UTF-8 | 编码方式 |
| <font color="blue">shell</font> |-| shell命令 |
[exec source配置参数]

exec source是一种异步(*asynchronous*)source.当失败情况下并不能通知数据源,因此会产生数据丢失情况. 
exec source的一种典型应用场景为*tail -f*命令

## JMS Source

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.source.jms.JMSSource*或是别名 *jms*. |
| <font color="red">initialContextFactory</font> | - | JMS厂商的初始化环境配置.比如ActiveMQ为*org.apache.activemq.jndi.ActiveMQInitialContextFactory* |
| <font color="red">destinationName</font> | -| 消费目的地名称 |
| <font color="red">destinationType</font> | - | JMS目的地类型. *topic* 或 *queue* |
| <font color="red">providerURL</font> | -| JMS broker URL |
| <font color="blue">connectionFactory</font> | ConnectionFactory| JNDI连接工厂 |
| <font color="blue">messageSelector</font> | -| 用于消息过滤的选择器全限定名 |
| <font color="blue">userName</font> | - | JMS访问的用户名(如果provider要求) |
| <font color="blue">passwordFile</font> |-| JMS访问的密码文件(如果provider要求) |
| <font color="blue">batchSize</font> |100| 批次条目 |
| <font color="blue">converter.type</font> |DEFAULT| JMS消息转换为Event的消息转换器.实现 *org.apache.flume.source.jms.JMSMessageConverter* 接口|
| <font color="blue">converter.charset</font> |UTF-8| 消息转换时的编码方式|
| <font color="blue">converter.*</font> |UTF-8| 转换器参数配置|
[jms source配置参数]

由于JMS规范有不同的厂商实现, 因此厂商依赖包必须加载进来

### 自定义JMS消息转换器
Flume内部已经提供接口 *org.apache.flume.source.jms.JMSMessageConverter*, 可非常方便自定义的JMS消息转换为Event实现

## 编写自己的Source
Source从数据来源(producer或last sink)接收数据,转换为Event,并发送到相应的Channel.这个过程是在一个事务中完成的.event发送给chanel有两种方式:
- single event处理: 这是通过调用 *org.apache.flume.channel.ChannelProcessor.processEvent()* 方法实现
- batch events处理: 这是通过调用 *org.apache.flume.channel.ChannelProcessor.processEventBatch()* 方法实现
为了降低负载,建议使用批次处理的方式.

### 轮询(*Pollable*)Source
Pollable Source并不在自身的线程中运行, 而是由flume框架控制的.其对应的抽象类为 *org.apache.flume.source.AbstractPollableSource*. 当Event准备好时,返回 *PollableSource.Status.READY*,使得消息被处理;否则返回 *PollableSource.Status.BACKOFF*.

### 事件驱动(*Event-Driven*)Source 
Event-Driven Source完全由在自身线程中运行. 对应的抽象类为*org.apache.flume.source.AbstractEventDrivenSource*.需自己完全处理事件接收回调触发到推送到channel的完整流程.




[^1]: mandatory "红色表示必选参数"
[^2]: optional "蓝色表示可选参数"
[^3]: httpsource说明 "可接受GET或POST请求.GET用于实验性的情况下"
[^4]: SysLog_UDP_Source配置 "SysLog UDP Source 配置"
[^5]: SysLog_Multiport_Source配置 "Multiport SysLog Source 配置"
