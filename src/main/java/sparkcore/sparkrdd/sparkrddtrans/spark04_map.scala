package sparkcore.sparkrdd.sparkrddtrans

import org.apache.spark.{SparkConf, SparkContext}

object spark04_map {
  def main(args: Array[String]): Unit = {
    //TODO 建立spark框架
    val sparkConf = new SparkConf().setMaster("local[*]").setAppName("wordCount")
    val sparkSession = new SparkContext(sparkConf)
    //分区：rdd的计算分区内的数据是逐个执行的
    //只有前面的数据执行完毕之后，才会执行下一个。
    //分区内的数据执行是有序的，不同分区的数据计算是无序的
    val rddtest=sparkSession.makeRDD(List(1,2,3,4),2)
    val maprdd1=rddtest.map(
      num=>{
        println("............"+num)
        num
      }
    )
    val maprdd2 =rddtest.map(
      num=>{
        println("############"+num)
        num
      }
    )
    maprdd1.collect()
    maprdd2.collect()

    // TODO 关闭连接,释放Spark框架环境
    sparkSession.stop()
  }

}
