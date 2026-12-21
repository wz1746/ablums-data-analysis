package sparkSQL

import org.apache.spark.SparkConf
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Dataset, Row, SparkSession}
import org.sparkproject.jetty.server.Authentication.User
import org.apache.spark.rdd
object saprk12_rdd_df_ds {
  def main(args: Array[String]): Unit = {
    //TODO 建立spark-sql框架环境
    val sparkConf =new SparkConf().setMaster("local").setAppName("sparksql")
    val sparksession: SparkSession=SparkSession.builder.config(sparkConf).getOrCreate()
    import  sparksession.implicits._
    //TODO执行互相装换操作
    val value_rdd: RDD[(Int,String,Int)]=sparksession.sparkContext.makeRDD(List((1,"张三",20)))
    //TODO rdd<=>df
    val value_frame:DataFrame=value_rdd.toDF("id","name","age")
    val frameTordd:RDD[Row]=value_frame.rdd
    //todo df<=>rdd
//    val value_dateset:Dataset[User]=value_frame.as[User]
//    val setToframe:DataFrame=value_dateset.toDF()
//    setToframe.show()
    //rdd<=>ds
    val rddtods=value_rdd.map({
      case(id,name,age)=>{
        User(ids=id, names =name, ages = age)
      }
    }).toDS()
    val dsTordd:RDD[User]=rddtods.rdd
   sparksession.close()
  }
  case class User(ids:Int,names:String,ages:Int)
}
