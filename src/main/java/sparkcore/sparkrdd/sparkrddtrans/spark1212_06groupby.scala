package sparkcore.sparkrdd.sparkrddtrans

import org.apache.spark.rdd.RDD
import org.apache.spark.{SparkConf, SparkContext, rdd}

object spark1212_06groupby {
  def main(args: Array[String]): Unit = {
    //TODO 建立spark框架
    val sparkConf = new SparkConf().setMaster("local").setAppName("wordCount")
    val sparkSession = new SparkContext(sparkConf)


    val rddtest=sparkSession.makeRDD(List(1,2,3,4),2)
    def groupfunc(num:Int)={
       num%2
      //0,1
    }
    val resvalue:RDD[(Int,Iterable[Int])]=rddtest.groupBy(groupfunc)
    resvalue.collect().foreach(println)
    // TODO 关闭连接,释放Spark框架环境
    sparkSession.stop()
  }

}
