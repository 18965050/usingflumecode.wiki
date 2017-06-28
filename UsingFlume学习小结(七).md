## Event
Event是flume中传递的数据.其对应的源码如下:
```
package org.apache.flume;
public interface Event {
	//获取头
	public Map<String, String> getHeaders();

	//设置头
	public void setHeaders(Map<String, String> headers);

	//获取body
	public byte[] getBody();

	//设置body
	public void setBody(byte[] body);
}
```

Event由EventBuilder构建.
```
public class EventBuilder {
	//body+header
	public static Event withBody(byte[] body, Map<String, String> headers);

	//only body
	public static Event withBody(byte[] body);

	//body+header+编码方式.
	public static Event withBody(String body, Charset charset,
								 Map<String, String> headers);

	//body+编码方式
	public static Event withBody(String body, Charset charset);
}
```

## Client SDK
client sdk 用于构造event数据传递给source.通过 *RpcClientFactory* 来构造 *RpcClient* 实例
```
package org.apache.flume.api;
public interface RpcClient {
	//获取批次大小
	public int getBatchSize();

	//put单个event
	public void append(Event event) throws EventDeliveryException;

	//put批次events. 如果events数量大于批次数量,将会被切分为多个批次
	public void appendBatch(List<Event> events) throws EventDeliveryException;

	//检查是否存活
	public boolean isActive();

	//关闭
	public void close() throws FlumeException;
}
```

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">client.type</font> | - | *default,default_loadbalance,default_failover, thrift* |
| <font color="blue">batch-size</font> | 100| 批次大小 |
| <font color="blue">hosts</font> | - |host集合 | 
| <font color="blue">hosts.&lt;hostalis&gt;</font> | - |*hostname:port*格式的host配置 | 

[rpc client配置参数]

### Default RPC Client(*NettyAvroRpcClient*)

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="blue">connect-timeout</font> | 20 | 连接超时. 单位: *s* |
| <font color="blue">request-timeout</font> | 20 | 批次完成的请求超时. 单位: *s* |
| <font color="blue">compression-type</font> | -| 压缩算法.不填或*deflate* |
| <font color="blue">compression-level</font> | 6 |压缩等级.值越高压缩率越高 | 
| <font color="blue">ssl</font> | false |是否启用ssl | 
| <font color="blue">trust-all-certs</font> | false |true情况下所有ssl证书均被接受 | 
| <font color="blue">truststore</font> | - |授信库地址. ssl true情况下生效 |
| <font color="blue">truststore-password</font> | - |授信库秘钥 |
| <font color="blue">truststore-type</font> | JKS |Java授信库类型 |
| <font color="blue">maxIoWorkers</font> | 10 |最大工作线程 |

[default rpc client配置参数]

### Load-Balancing RPC Client
load-balancing rpc client和load-balancing sink processor类似, 有*random*和*round-robin*两种方式来挑选agent

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="blue">backoff</font> | false | 当设置为true时,在规避周期(*backoff period*)内失败的client不会被尝试重新连接 |
| <font color="blue">maxBackoff</font> | - | 最大规避周期. 单位: *ms* |
| <font color="blue">host-selector</font> | round_robin| load-balance方式 |

[load-balancing rpc client配置参数]

### Failover RPC Client
failover rpc client和failover sink processor类似,先选择优先级最高的client. 当次client连接失败后,选择第二优先级高的.以此类推...

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="blue">client.type</font> | default_failover | &nbsp; |
| <font color="blue">max-connections</font> | 5 | 最大连接次数 |

[failover rpc client配置参数]

### Thrift RPC Client
thrift rpc client用于不同语言之间的连接

## Embedded Agent
嵌入式agent可嵌入第三方框架中.相比于rpc client,其优点在于嵌入式agent含有一个channel,能在应用内缓存数据.
```
public class EmbeddedAgent {
	//构造函数.名称中不能有空白字符
	public EmbeddedAgent(String name);

	//配置
	public void configure(Map<String, String> configuration) throws FlumeException;

	//启动
	public void start() throws FlumeException;

	//单个发送Event
	public void put(Event event) throws EventDeliveryException;

	//批次发送Event
	public void putAll(List<Event> events) throws EventDeliveryException;

	//停止
	public void stop() throws FlumeException;
}
```

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="blue">source.type</font> | embedded | &nbsp; |
| <font color="red">channel.type</font> | - | channel类型 |
| <font color="red">channel.*</font> | - | channel配置参数 |
| <font color="red">sinks</font> | - | agent使用的sink集合 |
| <font color="red">&lt;sinkname&gt;.type</font> | - | embed agent只能使用avro sink, 因此这里只能配置avro |
| <font color="red">&lt;sinkname&gt;.*</font> | - | sink参数配置 |
| <font color="blue">processor.type</font> | - | 如果配置有多个sink,这里指定sink processor类型(*load-balancing或failover*) |
| <font color="blue">processor.*</font> | - | sink processor参数配置 |

[embed agent配置参数]

## log4j Appenders
略