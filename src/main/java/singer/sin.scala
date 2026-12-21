package singer

import org.apache.hadoop.hbase.client.{ConnectionFactory, Put}
import org.apache.hadoop.hbase.util.Bytes
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}
object sin {
  def main(args: Array[String]): Unit = {
    def HbaseSavedf(dataFrame: DataFrame,mytable:String,stucter:String){
      // 创建HBase配置对象
      val conf = HBaseConfiguration.create()

      // 指定HBase的ZooKeeper地址
      conf.set("hbase.zookeeper.quorum", "spark01,spark02,spark03")
      conf.set("hbase.zookeeper.property.clientPort", "2181")

      // 创建HBase连接
      val connection = ConnectionFactory.createConnection(conf)
      // 创建示例数据
      // 将数据写入HBase表
      dataFrame
        .write
        .format("org.apache.hadoop.hbase.spark")
        .option("hbase.table.name", mytable)
        .option("hbase.externaltable.tableName", mytable)
        .option("hbase.columns.mapping", stucter)
        .save()
      connection.close()
    }

    //创建hbase连接

    val sparkConf = new SparkConf().setMaster("local").setAppName("sparkSinger")
    val spark = SparkSession.builder().config(sparkConf).getOrCreate()
    val local="datas/albums.csv"
    val df=spark.read.option("header", "true").csv(local)
    df.createOrReplaceTempView("user")
    //统计各类型专辑的数量 专辑在发行后的第一个月取得了多少销量
    val df1=spark.sql("select genre,count(*) as genre_count,sum(num_of_sales) as sales_sum from user group by genre")
    println("df1")

    df1.show()
    val rdd1 = df1.rdd

//    rdd1.foreachPartition(item => {
//      // 1. 创建 HBase 配置对象
//      val conf = HBaseConfiguration.create()
//      conf.set("hbase.zookeeper.quorum", "spark01,spark02,spark03")
//      conf.set("hbase.zookeeper.property.clientPort", "2181")
//      conf.set("hbase.client.encoding.fallback","UTF-8")
//
//      // 2. 创建 HBase 连接和表对象
//      val connection = ConnectionFactory.createConnection(conf)
//      val table = connection.getTable(TableName.valueOf("df1"))
//
//      try {
//        item.foreach(row => {
//          // 3. 获取 RDD 中的元素
//          val genre = row.getAs[String]("genre")
//          val genre_count = row.getAs[Long]("genre_count").toString// count(*)的结果类型是Long
//          val sales_sum = row.getAs[Double]("sales_sum").toString // sum(*)的结果类型是Long
//
//          // 4. 获取 Put 对象，添加数据
//          val put = new Put(Bytes.toBytes(genre))
//          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("genre"), Bytes.toBytes(genre))
//          put.addColumn(Bytes.toBytes("cf2"), Bytes.toBytes("genre_count"), Bytes.toBytes(genre_count))
//          put.addColumn(Bytes.toBytes("cf2"), Bytes.toBytes("sales_sum"), Bytes.toBytes(sales_sum))
//
//          // 5. 表添加 Put
//          table.put(put)
//        })
//      } finally {
//        // 6. 关闭表和连接
//        table.close()
//        connection.close()
//      }
//    })
    //统计近20年每年发行的专辑数量和单曲数量
    val df2=spark.sql("select year_of_pub ,count(*) as year_count,sum(num_of_tracks) as year_musical_num from  user where year_of_pub>2005  group by year_of_pub")
    println("df2")
    df2.show()
    val rdd2 = df2.rdd
//    rdd2.foreachPartition(item => {
//      // 1. 创建 HBase 配置对象
//      val conf = HBaseConfiguration.create()
//      conf.set("hbase.zookeeper.quorum", "spark01,spark02,spark03")
//      conf.set("hbase.zookeeper.property.clientPort", "2181")
//      conf.set("hbase.client.encoding.fallback","UTF-8")
//      // 2. 创建 HBase 连接和表对象
//      val connection = ConnectionFactory.createConnection(conf)
//      val table = connection.getTable(TableName.valueOf("df2"))
//
//      try {
//        item.foreach(row => {
//          // 3. 获取 RDD 中的元素
//          val year_of_pub = row.getAs[String]("year_of_pub")
//          val year_count = row.getAs[Long]("year_count").toString
//          val year_musical_num = row.getAs[Double]("year_musical_num").toString
//
//          // 4. 获取 Put 对象，添加数据
//          val put = new Put(Bytes.toBytes(year_of_pub))
//          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("year_of_pub"), Bytes.toBytes(year_of_pub))
//          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("year_count"), Bytes.toBytes(year_count))
//          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("year_musical_num"), Bytes.toBytes(year_musical_num))
//
//          // 5. 表添加 Put
//          table.put(put)
//        })
//      } finally {
//        // 6. 关闭表和连接
//        table.close()
//        connection.close()
//      }
//    })
    //    HbaseSavedf(df2,"df2","year_of_pub STRING :key, year_count STRING general:year_count,year_musical_num STRING general:year_musical_num")
    //分析总销量前五的专辑类型的各年份销量

    ///搜索前五的专辑

    val df3=spark.sql("select genre as genre_id,sum(num_of_sales) as sales_genre from user group by genre order by sales_genre DESC LIMIT 5; ")
    println("df3")
    df3.show()

    df3.createOrReplaceTempView("tmp")
    val df4=spark.sql("select * from user inner join tmp on user.genre=tmp.genre_id")
    println("df4")
    df4.show()
    df4.createOrReplaceTempView("tmp2")
    val df5=spark.sql("select genre,year_of_pub,sum(num_of_sales) as sales from tmp2 group by genre,year_of_pub order by genre,year_of_pub")
    println("df5")
    df5.show()
    val rdd5 = df5.rdd
//    rdd5.foreachPartition(item => {
//      // 1. 创建 HBase 配置对象
//      val conf = HBaseConfiguration.create()
//      conf.set("hbase.zookeeper.quorum", "spark01,spark02,spark03")
//      conf.set("hbase.zookeeper.property.clientPort", "2181")
//      conf.set("hbase.client.encoding.fallback","UTF-8")
//      // 2. 创建 HBase 连接和表对象
//      val connection = ConnectionFactory.createConnection(conf)
//      val table = connection.getTable(TableName.valueOf("df5"))
//
//      try {
//        item.foreach(row => {
//          // 3. 获取 RDD 中的元素
//          val genre = row.getAs[String]("genre")
//          val year_of_pub = row.getAs[String]("year_of_pub")
//          val sales = row.getAs[Double]("sales").toString
//
//          // 4. 获取 Put 对象，添加数据
//          val put = new Put(Bytes.toBytes(genre))
//          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("genre"), Bytes.toBytes(genre))
//          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("year_of_pub"), Bytes.toBytes(year_of_pub))
//          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("sales"), Bytes.toBytes(sales))
//
//          // 5. 表添加 Put
//          table.put(put)
//        })
//      } finally {
//        // 6. 关闭表和连接
//        table.close()
//        connection.close()
//      }
//    })
    //    HbaseSavedf(df5,"df5","genre STRING :key,year_of_pub STRING general:year_of_pub,sales STRING general:sales")
    //分析总销量前五的专辑类型，在不同评分体系中的平均评分
    val df6=spark.sql("select genre,avg(rolling_stone_critic) as rolling_avg,avg(mtv_critic) as mtv_avg,avg(music_maniac_critic) as music_maniac_avg from tmp2 group by genre")
    println("df6")
    df6.show()
    val rdd6 = df6.rdd
//    rdd6.foreachPartition(item => {
//      // 1. 创建 HBase 配置对象
//      val conf = HBaseConfiguration.create()
//      conf.set("hbase.zookeeper.quorum", "spark01,spark02,spark03")
//      conf.set("hbase.zookeeper.property.clientPort", "2181")
//      conf.set("hbase.client.encoding.fallback","UTF-8")
//      // 2. 创建 HBase 连接和表对象
//      val connection = ConnectionFactory.createConnection(conf)
//      val table = connection.getTable(TableName.valueOf("df6"))
//
//      try {
//        item.foreach(row => {
//          // 3. 获取 RDD 中的元素
//          val genre = row.getAs[String]("genre")
//          val rolling_avg = row.getAs[Double]("rolling_avg").toString
//          val mtv_avg = row.getAs[Double]("mtv_avg").toString
//          val music_maniac_avg = row.getAs[Double]("music_maniac_avg").toString
//
//          // 4. 获取 Put 对象，添加数据
//          val put = new Put(Bytes.toBytes(genre))
//          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("genre"), Bytes.toBytes(genre))
//          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("rolling_avg"), Bytes.toBytes(rolling_avg))
//          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("mtv_avg"), Bytes.toBytes(mtv_avg))
//          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("music_maniac_avg"), Bytes.toBytes(music_maniac_avg))
//
//          // 5. 表添加 Put
//          table.put(put)
//        })
//      } finally {
//        // 6. 关闭表和连接
//        table.close()
//        connection.close()
//      }
//    })
    // HbaseSavedf(df6,"df6","genre STRING :key, rolling_avg STRING general:rolling_avg,mtv_avg STRING general:mtv_avg,music_maniac_avg STRING general:music_maniac_avg")
    spark.close()
  }}
