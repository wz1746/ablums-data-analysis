package sparkSQL

import org.apache.spark.SparkConf
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SparkSession}

object spark10_df {
  def main(args: Array[String]): Unit = {
    val sparkConf =new SparkConf().setMaster("local").setAppName("sparksql")
    val sparksession: SparkSession=SparkSession.builder.config(sparkConf).getOrCreate()

    val df:DataFrame=sparksession.read.json("datas/user.json")
//    df.show()
    val valued : RDD[Row] =df.rdd
    valued.collect().foreach(println)
    df.createOrReplaceTempView("user")
    val strsql1="select * from user"
    val strsql2="select age ,username from user"
    val strsql3="select avg(age) from user"
//    sparksession.sql("select * from user").show()
//    sparksession.sql(strsql3).show()
    //dsl语言
    import  sparksession.implicits._
    df.select("age","username").show()
    df.select($"age"+1).show()
    df.select('age+1).show()

    sparksession.close()






  }

}
