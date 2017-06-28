# Hadoop和HBase的简单介绍

## Hadoop


- Hadoop的核心之一:HDFS(*Hadoop Distributed File System*),是不可变的(*immutable*),文件只能被添加(*append*)或删除(*delete*), 而不能修改(*update*)

- Hadoop对所有数据进行复制(*replication*),复制数量由复制因子指定, 默认为3. Hadoop默认复制不会复制在同一个机架(Rack)内

- Hadoop的最小文件单位是块(*block*). Hadoop中每个文件最小拥有一个块. 块大小可进行配置. 一般的配置为128M~512M

- HDFS由两种类型的server组成:
	1. NameNode: 主备构成. 负责文件和块的元数据(*metadata*)存储, 块的位置
	2. DataNode: 多个并行构成. 负责块数据存储
	
- HDFS数据格式可分为可切割的(*splittable*)和不可切割的(*unsplittable*). 可切割的是说一个文件可根据记录边界可靠的被切割为多块. 可切割文件是Map-Reduce友好的文件, 因为这会加快Mapper阶段的并行处理

- HDFS可存放二进制数据和文本数据. 但建议存放二进制数据, 这是由于二进制数据能有效的表明数据是否完整. Hadoop中一个常用的二进制数据格式为Avro. MapReduce, Hive, Pig等均支持Avro, 且Avro也支持Snappy,Deflate/bz2等压缩方式

- MapReduce处理流程(略)

## HBase
这玩意和MongoDB, Cassandra等等类似, 是个数据存储仓储, 这里不赘述了.