package sparkcore.sparkrdd.sparkrddtrans

import java.text.SimpleDateFormat
import org.apache.spark.rdd.RDD
import org.apache.spark.{SparkConf, SparkContext, rdd}

object spark1212_07groupby {
  def main(args: Array[String]): Unit = {
    //TODO 建立spark框架
    val sparkConf = new SparkConf().setMaster("local").setAppName("wordCount")
    val sparkSession = new SparkContext(sparkConf)
    val rddtest = sparkSession.textFile("datas/apache.log")
    //todo map(转换函数：转换原数据格式)
    val finaldata=rddtest.map(
      lines=>{
        val datas=lines.split(":")
        datas(1)
      }
    )
    //梳理时间
    val sdf=new SimpleDateFormat("dd/MM/yyyy:HH:mm:ss")

    val resvalue=finaldata.groupBy(word=>word)
    val  wordTocount=resvalue.map{
      case (word,list)=>{
        (word,list.size)
      }
    }
    wordTocount.collect().foreach(println)
    resvalue.collect().foreach(println)
    // TODO 关闭连接,释放Spark框架环境
    sparkSession.stop()
  }

}
