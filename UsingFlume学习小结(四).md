# Channel

channel在flume中起到数据暂存, 缓冲的作用.尤其对于存在高峰或低谷访问的情况.在高峰访问时,channel缓冲处理不过来的数据,并在非高峰时期推送给sink进行处理

## Channel Transaction

![panel](attachment/img/channel-transaction.png)

## Memory Channel
memory channel是一个高速(内存操作),FIFO(*First In First Out*)队列, 事务(*Transaction*)可能存在数据丢失的channel.需注意的是,当事务(Source-Side事务和Sink-Side事务)回滚时,Event会被重新放入队列头部,而不是尾部,以保证下一个获取的Event就是回滚的Event

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.channel.MemoryChannel*或是别名 *memory*. |
| <font color="blue">capacity</font> | 100| 可容纳Event的最大数量(注意sink-side事务成功是会删除event的) |
| <font color="blue">transactionCapacity</font> | 100 | 一次事务的最大Event容量 |
| <font color="blue">byteCapacity</font> | JVM堆内存的80%| 堆内存允许使用的最大容量 |
| <font color="blue">byteCapacityBufferPercentage</font> | 20| byteCapacity的百分比.用于缓存Event Header |
| <font color="blue">keep-alive</font> | 3| 等待souce put 或 sink take 完成的最长时间.单位: *s* |

[memory channel配置参数]

## File Channel

|  参数   |   默认值    |  说明    |
| :---------- | :----------: | :----------: |
| <font color="red">type</font> | - | 可以是全限定名 *org.apache.flume.channel.file.FileChannel*或是别名 *file*. |
| <font color="blue">capacity</font> | 1000000| 可容纳Event的最大数量(注意sink-side事务成功是会删除event的) |
| <font color="blue">transactionCapacity</font> | 1000 | 一次事务的最大Event容量 |
| <font color="blue">checkpointDir</font> | ~/flume/filechannel/checkpoint |checkpoint输出目录 |
| <font color="blue">dataDirs</font> | ~/flume/filechannel/data| 逗号分隔的数据存储目录. 当配置为挂载(*mount*)不同磁盘的不同目录时,可通过并发操作提升性能 |
| <font color="blue">useDualCheckpoints</font> | false| 是否备份checkpoint当其被写出.当设置为true时必须设置backupCheckpointDir |
| <font color="blue">backupCheckpointDir</font> | -| checkpoint备份路径. 防止主checkpoint数据不完整或崩溃时,重放(*replay*)数据 |
| <font color="blue">checkpointInterval</font> | 30| checkpoint时间间隔. 单位:*s* |
| <font color="blue">maxFileSize</font> | 1623195647| 最大文件长度. 当大于设置值时, 会在同一目录生成新的文件 |
| <font color="blue">minimumRequiredSpace</font> | 524288000| 最小挂载磁盘保留空间大小.防止数据不完整或崩溃. 这个值的最小值一般不能小于 1048576(1 MB). 单位: *byte*|
| <font color="blue">keep-alive</font> | 3| 等待souce put 或 sink take 完成的最长时间.单位: *s* |

[file channel配置参数]