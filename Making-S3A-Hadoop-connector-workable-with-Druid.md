[Apache Druid](http://druid.io/) is a high-performance real-time analytics database. Druid is a unique type of database that combines ideas from [OLAP/analytic databases](https://en.wikipedia.org/wiki/Online_analytical_processing), [timeseries databases](https://en.wikipedia.org/wiki/Time_series_database), and [search systems](https://en.wikipedia.org/wiki/Full-text_search) to enable new use cases in real-time architectures. For building a framework for time series trend analysis, prediction model and anomaly detection, I decided to use Druid. As per the requirements, apart from real-time data ingestion, there is a need for batch-based data ingestion too in Druid. After reading several [blogs](http://druid.io/docs/latest/configuration/production-cluster.html) and [articles](https://medium.com/@leventov/the-problems-with-druid-at-large-scale-and-high-load-part-1-714d475e84c9) around the production environment setup of Druid cluster for handling petabytes of data, I decided to follow the below architecture:
* 2 nodes as Druid master which run Druid [Coordinator](http://druid.io/docs/latest/design/coordinator.html) and [Overlord](http://druid.io/docs/latest/design/overlord.html) processes. Two nodes are for high-availability.
* 2 nodes as Druid query server which run Druid [Broker](http://druid.io/docs/latest/design/broker.html) process. Two nodes are for high-availability and for defining two tiers of queries, i.e. `hot` and `_default_tier`. Additionally, [Router](http://druid.io/docs/latest/development/router.html) process on one node for a unique gateway to all Druid API access. 
* 3 nodes as Druid data server which run Druid [Historical](http://druid.io/docs/latest/design/historical.html) and [MiddleManager](http://druid.io/docs/latest/design/middlemanager.html) processes. Also, three nodes of [Zookeeper](http://zookeeper.apache.org/) are also leveraged for running Druid Historical process. [Caffeine](https://github.com/ben-manes/caffeine) is used for query results caching. 
* 3 Zookeeper nodes for management of Druid current cluster state.
* Druid Metadata database node for running Postgres along with [Grafana](https://grafana.com/) for visualizing Druid cluster metrics.
* S3 as a Druid [Deep storage](http://druid.io/docs/latest/design/index.html#deep-storage) and also for jobs logs storage.

Below image precisely depicted the Druid architecture. 
![Druid Architecture Image (courtesy: Florian Troßbach)](https://blog.codecentric.de/files/2016/08/Druid.png)
**An image is taken from the article [Realtime Fast Data Analytics with Druid](https://blog.codecentric.de/en/2016/08/realtime-fast-data-analytics-druid/) by Florian Troßbach**
 
## Why Druid with workable S3A Hadoop connector is required?
* Firstly, S3A connector is the newest connector with Hadoop. As per the [AmazonS3 Hadoop wiki](https://wiki.apache.org/hadoop/AmazonS3), previous connectors, i.e., S3 and S3N are deprecated now. With S3A connector there is no need of explicitly providing AWS_ACCESS_KEY & AWS_SECRET_KEY. S3A connector determines the credentials and role from `EC2 IAM` profile, that makes Druid common runtime properties files much simpler and more generic.
* Secondly, although even if you are not planning to run [Druid indexing](http://druid.io/docs/latest/ingestion/hadoop.html) job on Hadoop cluster, for ingesting [Parquet format data](https://parquet.apache.org/) into the Druid, index job should be of `type: index_hadoop` and hence workable S3A connector is required. Druid supports Parquet format through [parquet extension](http://druid.io/docs/latest/development/extensions-contrib/parquet.html). Since in my case data is in the Parquet format, I need to make it workable.

## Druid current state with S3A Hadoop Connector
I am writing this article with perspective to Druid [version-0.12.3](http://druid.io/docs/0.12.3/design/index.html). Recently, Druid released a new version but till yet I haven't evaluated it for S3A connector.
* If you try to run a`index_hadoop` job using Druid index jobs specs like below
 ```JSON
 "tuningConfig": {
    "type": "hadoop",
    "jobProperties": {
       "fs.s3a.endpoint": "s3.ca-central-1.amazonaws.com",
       "fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
       "fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
       "io.compression.codecs":  "org.apache.hadoop.io.compress.GzipCodec,org.apache.hadoop.io.compress.DefaultCodec,org.apache.hadoop.io.compress.BZip2Codec,org.apache.hadoop.io.compress.SnappyCodec"
    }
 }
 ```
 you will get an exception with stacktrace like below:
 ```
Caused by: java.lang.NoSuchMethodError: com.amazonaws.services.s3.transfer.TransferManager.<init>(Lcom/amazonaws/services/s3/AmazonS3;Ljava/util/concurrent/ThreadPoolExecutor;)V
 	at org.apache.hadoop.fs.s3a.S3AFileSystem.initialize(S3AFileSystem.java:287) ~[?:?]
 	at org.apache.hadoop.fs.FileSystem.createFileSystem(FileSystem.java:2669) ~[?:?]
 	at org.apache.hadoop.fs.FileSystem.access00(FileSystem.java:94) ~[?:?]
 	at org.apache.hadoop.fs.FileSystem$Cache.getInternal(FileSystem.java:2703) ~[?:?]
 	at org.apache.hadoop.fs.FileSystem$Cache.get(FileSystem.java:2685) ~[?:?]
 	at org.apache.hadoop.fs.FileSystem.get(FileSystem.java:373) ~[?:?]
 	at org.apache.hadoop.fs.Path.getFileSystem(Path.java:295) ~[?:?]
 ```
 This is because of the usage of incompatabile version of the hadoop-client libraries and aws-sdk library in Druid    code. This issue can be fixed either bumping the hadoop `hadoop.compile.version` variable to value `2.8.3` from  `2.7.3` or by downgrading `aws.sdk.version` to one lower from `1.10.77` in maven [pom.xml file](https://github.com/apache/incubator-druid/blob/0.12.3/pom.xml). I decided to follow the first option and after bumping the version, re-built the Druid distribution.
* After fixing libraries incompatablilty issue, I faced another issue related to the storage path of segment file. Since Druid follows S3n connector, hence default `segmentOutputPath` value is based on `s3n://` uri instead of `s3a://`. Below is the generated sample job spec for the index job.
```JSON
    "ioConfig" : {
      "type" : "hadoop",
      "inputSpec" : {
        "type" : "static",
        "paths" : "s3a://experiment-druid/input_data/wikiticker-2015-09-12-sampled.json.gz"
      },
      "metadataUpdateSpec" : null,
      "segmentOutputPath" : "s3n://daas-experiment-druid/deepstorage"
    },
```
As per the [`hadoop-index`](http://druid.io/docs/latest/ingestion/hadoop.html) documentation, we can provide `segmentOutputPath` in `ioconfig` of the index job spec however, I was getting an error while providing a segment path. For fixing this issue, I found property `useS3aSchema` in class [`S3DataSegmentPusherConfig`](https://github.com/apache/incubator-druid/blob/0.13.0-incubating/extensions-core/s3-extensions/src/main/java/org/apache/druid/storage/s3/S3DataSegmentPusherConfig.java) in druid source-code. Setting following below property in druid properties will fix this issue.
```
druid.storage.useS3aSchema=true
```
* Final issue I faced for making it workable was a runtime exception while pushing segment to the S3 deep-storage. Following below is the stacktrace of the execption 
```
java.io.IOException: Output Stream closed
at org.apache.hadoop.fs.s3a.S3AOutputStream.checkOpen(S3AOutputStream.java:83) ~[hadoop-aws-2.8.3.jar:?]
at org.apache.hadoop.fs.s3a.S3AOutputStream.flush(S3AOutputStream.java:89) ~[hadoop-aws-2.8.3.jar:?]
at java.io.FilterOutputStream.flush(FilterOutputStream.java:140) ~[?:1.8.0_191]
at java.io.DataOutputStream.flush(DataOutputStream.java:123) ~[?:1.8.0_191]
```
Thanks to the Druid user discussion [thread](https://groups.google.com/forum/#!msg/druid-user/i3qK0u5BDGM/iyjShu8EAQAJ) and [pull request](https://github.com/apache/incubator-druid/compare/0.11.0...hoesler:feature/hadoop2.8) raised by [Christoph Hösler](https://github.com/hoesler), I was able to fixed the problem by commenting out `flush` statement in class [JobHelper](/indexing-hadoop/src/main/java/io/druid/indexer/JobHelper.java).

## Making S3A Hadoop connector workable in a whole
Compiling fixes of all the issues mentioned above, to make S3A Hadoop connector viable with Druid, follow the following steps
* Rebuild the Druid-0.12.3 source-code branch after changing the `hadoop.compile.version` property value to `2.8.3` and commenting `flush` statement in class JobHelper by using command `mvn clean package -DskipTests`
* Replace `druid-hdfs-storage` with newly built artifacts in Druid `extensions` folder.
* Copy `hadoop-client` libraries to `2.8.3` in Druid `hadoop-dependencies` folder.

Finally, for testing, you can use example [index-jobs](https://github.com/abhioncbr/druid-ansible/tree/druid_setup/example-jsons) published in my Github repo. 

Happy Druid Exploration!!