package Categoty_Top

import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{ConnectionFactory, Put}
import org.apache.hadoop.hbase.util.Bytes
import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}

object CategoryTop10 {
  def main(args: Array[String]): Unit = {
    //todo
     val arg="datas/user_session.txt"
    val sparkConf =new SparkConf().setMaster("local[*]").setAppName("sparkSQL")
    val spark = SparkSession.builder().config(sparkConf).getOrCreate()
    //读取文件
    val df:DataFrame=spark.read.json(arg)
    //创建数据表
    df.createOrReplaceTempView("user")
    //
   val a="SELECT "+
    " category_id,SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) AS view_count, "+
     "SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchase_count, "+
     "SUM(CASE WHEN event_type = 'cart' THEN 1 ELSE 0 END) AS cart_count "+
     " FROM user GROUP BY category_id ORDER BY view_count DESC LIMIT 10;"
    val df6=spark.sql(a)
    val rdd6 = df6.rdd
        rdd6.foreachPartition(item => {
          // 1. 创建 HBase 配置对象
          val conf = HBaseConfiguration.create()
          conf.set("hbase.zookeeper.quorum", "spark01,spark02,spark03")
          conf.set("hbase.zookeeper.property.clientPort", "2181")
          conf.set("hbase.client.encoding.fallback","UTF-8")
          // 2. 创建 HBase 连接和表对象
          val connection = ConnectionFactory.createConnection(conf)
          val table = connection.getTable(TableName.valueOf("CategoryTop10"))

          try {
            item.foreach(row => {
              // 3. 获取 RDD 中的元素
              val genre = row.getAs[Any]("category_id").toString
              val rolling_avg = row.getAs[Any]("view_count").toString
              val mtv_avg = row.getAs[Any]("purchase_count").toString
              val music_maniac_avg = row.getAs[Any]("cart_count").toString

              // 4. 获取 Put 对象，添加数据
              val put = new Put(Bytes.toBytes(genre))
              put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("category_id"), Bytes.toBytes(genre))
              put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("view_count"), Bytes.toBytes(rolling_avg))
              put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("purchase_count"), Bytes.toBytes(mtv_avg))
              put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("cart_count"), Bytes.toBytes(music_maniac_avg))

              // 5. 表添加 Put
              table.put(put)
            })
          } finally {
            // 6. 关闭表和连接
            table.close()
            connection.close()
          }
        })


    spark.close()
  }


}