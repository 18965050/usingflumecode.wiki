## Interceptors
- 拦截器位于Source和Channel之间, 起到Event过滤(*Filter*),变形(*Transform*)等作用
- 多个拦截器组成拦截器链(*Inteceptor Chain*)
- 拦截器中做得事情应该是轻量级的, 否则对整体的性能有极大的影响

### Timestamp Interceptor
timestamp拦截器在Event Header中添加以timestamp作为key的时间戳. 

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.interceptor.TimestampInterceptor$Builder*或是别名 *timestamp*. |
| <font color="blue">preserveExisting</font> | false| 当Event Header中存在的情况下, true表示不覆盖; false表示覆盖  |

[timestamp inteceptor配置参数]

### Host Interceptor
host interceptor会在Event Header中插入*hostHeader*参数指定的key,IP或域名作为value的条目

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.interceptor.HostInterceptor$Builder*或是别名 *host*. |
| <font color="blue">hostHeader</font> | host| 插入的key名称  |
| <font color="blue">useIP</font> | true| true情况下,插入式IP地址  |
| <font color="blue">preserveExisting</font> | false|当Event Header中host存在的情况下, true表示不覆盖; false表示覆盖  |

[host inteceptor配置参数]

### Static Interceptor
host interceptor会在Event Header中插入固定的key-value条目

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.interceptor.StaticInterceptor$Builder*或是别名 *static*. |
| <font color="blue">key</font> | key| key名称  |
| <font color="blue">value</font> | value| value值  |
| <font color="blue">preserveExisting</font> | false|当Event Header中存在的情况下, true表示不覆盖; false表示覆盖  |

[static inteceptor配置参数]

### Regex Filtering Interceptor
正则匹配的Event将会通过(*pass*)或被过滤掉(*drop*)

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.interceptor.RegexFilteringInterceptor$Builder*或是别名 *regex_filter*. |
| <font color="blue">regex</font> | .*| 正则表达式  |
| <font color="blue">excludeEvents</font> | false|正则匹配情况下, true表示过滤掉;false表示通过  |

[regex filter inteceptor配置参数]

### Morphline Interceptor
略

### UUID Interceptor

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.sink.solr.morphline.UUIDInterceptor$Builder*或是别名 *uuid*. |
| <font color="blue">headerName</font> | id| key名称  |
| <font color="blue">prefix</font> | -| 前缀  |
| <font color="blue">preserveExisting</font> | true|当Event Header中存在的情况下, true表示不覆盖; false表示覆盖(prefix+uuid)  |

[uuid inteceptor配置参数]

### 自定义Inteceptor
flume中提供有 *org.apache.flume.interceptor.Interceptor* 接口, 非常方便自定义Inteceptor的实现

## Selectors
Channel Selector用来决定从Source接收过来的Event发送给哪个Channel
由于一个Source可能对应多个Channel, 因此当一个Event发往Channel时,如果其中某个Channel没有收到,触发事务回滚而导致重发,可能存在Channel数据重复接收的情况

Flume Channel 选择器目前有两种: 复制选择器(*replicating*)和多路复用选择器(*multiplexing*)

### Replicating Channel Selector
复制选择器会将从Source接收的Event发往所有配置的Channel中. 复制选择器有一个参数: *optional*. 标明为*optional*的channel当发送不成功时,只会忽略(ignore),不会引起事务回滚.而不是*optional*的channel发送失败时会抛出*ChannelException*,引起事务回滚,从而Source会重发Event

### Multiplexing Channel Selector
多路复用选择器会根据Event Header中内容的不同而发往不同的channel. 如果Event Header中没有对应指定的条目, 则Event会被发往默认(*defalut*)的channel

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | multiplexing |
| <font color="blue">header</font> | flume.selector.header| 用于多路区分指定的key  |
| <font color="blue">mapping.&lt;hdr-value&gt;</font> | -| 用于多路区分匹配的值  |
| <font color="blue">optional.&lt;hdr-value&gt;</font> | -| 用于多路区分匹配的可选值.(channel接收失败不会引起事务回滚)|
| <font color="blue">default</font> | -| 默认channel  |

[multiplexing selector配置参数]

### 自定义Channel Selector

## Sink Groups and Sink Processors
- sink可被放在sink group中. sink group只能确保其中的某个sink被激活处理channel接收的Event.至于是哪个sink会被激活,则由sink processor来决定
- flume中提供了两种sinkprocessor来处理多sink选择的情况:
	1. load-balancing sink processor: *org.apache.flume.sink.LoadBalancingSinkProcessor*
	2. failover sink processor: *org.apache.flume.sink.FailoverSinkProcessor*

  (实际上还有个sinkprocessor: org.apache.flume.sink.DefaultSinkProcessor),用于处理单个sink的情况

### Load-Balancing Sink Processor
Load-Balancing Sink Processor有两种形式: 随机(*random*)和轮询(*round-robin*)	



|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | load_balance |
| <font color="blue">selector</font> | round_robin| round_robin或random, 也可用全限定名  |
| <font color="blue">backoff</font> | false| true情况下,失败的sink将被列入到黑名单中  |
| <font color="blue">selector.maxTimeOut</font> | 30000| 黑名单不增长变化的最大超时时长  |

[load-balancing sink processor配置参数]

### Failover Sink Processor
failover sink processor 只会挑选一个sink, 直到此sink fail,才会选取下一个sink来接收channel event. 一般依据优先级(*priority*)的高低来选择

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | failover |
| <font color="blue">priority.&lt;sink_name&gt;</font> | -| sink优先级  |
| <font color="blue">maxpenalty</font> | 30000|failed sink的最大退避(*backoff*)时间  |

[failover sink processor配置参数]