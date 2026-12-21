package sparkcore.sparkrdd.sparkrddtrans

import org.apache.spark.{SparkConf, SparkContext}

object spark03_map {

  def main(args: Array[String]): Unit = {
    //TODO 建立spark框架
    val sparkConf = new SparkConf().setMaster("local").setAppName("wordCount")
    val sparkSession = new SparkContext(sparkConf)
    //1.读取文件，获取一行一行的数据
    val rddtest = sparkSession.textFile("datas/apache.log")
    //todo map(转换函数：转换原数据格式)
    val finaldata=rddtest.map(
      lines=>{
        val datas=lines.split(":")
        datas(1)
      }
    )

    finaldata.collect().foreach(println)
    // TODO 关闭连接,释放Spark框架环境
    sparkSession.stop()


  }
}