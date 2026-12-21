package sparkcore.sparkrdd.sparkrddtrans

import org.apache.spark.{SparkConf, SparkContext}

object spark_2map {
  def main(args: Array[String]): Unit = {
    //TODO 建立spark框架
    val sparkConf = new SparkConf().setMaster("local").setAppName("wordCount")
    val sparkSession = new SparkContext(sparkConf)
    //1.读取文件，获取一行一行的数据
    // hello world
    val rddtest=sparkSession.makeRDD(List(1,2,3,4))
    //todo map(转换函数：转换原数据的格式)
    def mapFunction(num:Int)={
      num*2
    }
    val mapRdd =rddtest.map(mapFunction)
    mapRdd.collect().foreach(println)
    //todo 其他简写方式
    val mapRdd1=rddtest.map((num:Int)=>{num*2})
    val mapRdd2=rddtest.map((num:Int)=>num*2)
    val mapRdd3=rddtest.map((num)=>num*2)
    val mapRdd4=rddtest.map(num=>num*2)
    val mapRdd5=rddtest.map(_*2)
    mapRdd5.collect().foreach(println)
    // TODO 关闭连接,释放Spark框架环境
    sparkSession.stop()
  }
}
