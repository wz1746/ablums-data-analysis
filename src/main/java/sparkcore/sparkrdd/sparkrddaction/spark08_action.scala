package sparkcore.sparkrdd.sparkrddaction

import org.apache.spark.rdd.RDD
import org.apache.spark.{SparkConf, SparkContext}


object spark08_action {
  def main(args: Array[String]): Unit = {
    //TODO 建立spark框架
    val sparkConf = new SparkConf().setMaster("local").setAppName("wordCount")
    val sparkSession = new SparkContext(sparkConf)

    val rddvalue:RDD[Int]=sparkSession.makeRDD(List(1,2,3,4))
    //TODO -行动算子
    //reduce
    val resredc=rddvalue.reduce(_%_)
    println(resredc)
    //
    val rddint:Array[Int]=rddvalue.collect()
    println(rddint.mkString(","))

    val rdd1=rddvalue.count()
    val rdd2=rddvalue.first()
    val rdd3=rddvalue.take(3)
    println(rdd1,rdd2,rdd3.mkString(";"))
    //groupBykey,reducebykey
    val rddkv=sparkSession.makeRDD(List(
      ("a",1),("a",2),("b",3),("a",4))
    )
    val value1=rddkv.groupByKey()
    value1.collect().foreach(println)
    val value2=rddkv.reduceByKey((v1,v2)=>v1+v2)
    value2.collect().foreach(println)

    // TODO 关闭连接,释放Spark框架环境
    sparkSession.stop()
  }

}
